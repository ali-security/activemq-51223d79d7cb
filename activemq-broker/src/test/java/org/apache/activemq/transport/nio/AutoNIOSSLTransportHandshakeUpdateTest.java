/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.transport.nio;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CopyOnWriteArrayList;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;
import javax.net.ssl.SSLEngineResult.Status;
import javax.net.ssl.SSLSession;

import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.transport.DefaultTransportListener;
import org.apache.activemq.transport.tcp.TcpTransport;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Verifies that the NIO SSL transports of the auto+nio+ssl transport process
 * handshake updates requested by a client on an established connection:
 * TLSv1.3 KeyUpdates must be answered instead of piling up in the SSLEngine and
 * a TLSv1.2 renegotiation must not leave the connection stuck.
 *
 * The SSLEngine is scripted so that the TLSv1.3 KeyUpdate flow can be exercised
 * on JDKs that do not support TLSv1.3.
 */
public class AutoNIOSSLTransportHandshakeUpdateTest {

    private static final int BUFFER_SIZE = 1024;

    // records sent by the client to the scripted engine
    private static final byte KEY_UPDATE = 'K';
    private static final byte CLIENT_HELLO = 'R';
    private static final byte CLIENT_FINISHED = 'F';

    // record sent back by the scripted engine for every pending handshake message
    private static final byte HANDSHAKE_MESSAGE = 'H';

    private ServerSocketChannel serverChannel;
    private SocketChannel clientChannel;
    private SocketChannel brokerChannel;
    private int clientReceived;
    private final List<IOException> exceptions = new CopyOnWriteArrayList<IOException>();

    @Before
    public void setUp() throws Exception {
        serverChannel = ServerSocketChannel.open();
        serverChannel.socket().bind(new InetSocketAddress("127.0.0.1", 0));
        clientChannel = SocketChannel.open(serverChannel.socket().getLocalSocketAddress());
        clientChannel.configureBlocking(false);
        brokerChannel = serverChannel.accept();
        brokerChannel.configureBlocking(false);
        clientReceived = 0;
        exceptions.clear();
    }

    @After
    public void tearDown() throws Exception {
        if (clientChannel != null) {
            clientChannel.close();
        }
        if (brokerChannel != null) {
            brokerChannel.close();
        }
        if (serverChannel != null) {
            serverChannel.close();
        }
    }

    @Test(timeout = 30000)
    public void testKeyUpdatesAreFlushed() throws Exception {
        final ScriptedSSLEngine engine = new ScriptedSSLEngine();
        final AutoNIOSSLTransport transport = new AutoNIOSSLTransport(new OpenWireFormat(), brokerChannel.socket(),
                engine, null, ByteBuffer.allocate(BUFFER_SIZE));
        initialize(transport, engine);

        // a client requesting a flood of key updates without sending any data
        sendFromClient(repeat(KEY_UPDATE, 500));

        assertTrue("all key updates should be processed", Wait.waitFor(new Wait.Condition() {
            @Override
            public boolean isSatisified() throws Exception {
                transport.serviceRead();
                return engine.keyUpdates == 500;
            }
        }, 10000, 1));

        // each key update must have been answered, nothing may pile up in the engine
        assertEquals(0, engine.pendingHandshakeMessages);
        assertEquals(1, engine.maxPendingHandshakeMessages);
        assertEquals(HandshakeStatus.NOT_HANDSHAKING, transport.handshakeStatus);
        assertTrue(waitForClientToReceive(500));
        assertTrue(exceptions.isEmpty());
    }

    @Test(timeout = 30000)
    public void testRenegotiationCompletes() throws Exception {
        final ScriptedSSLEngine engine = new ScriptedSSLEngine();
        final AutoNIOSSLTransport transport = new AutoNIOSSLTransport(new OpenWireFormat(), brokerChannel.socket(),
                engine, null, ByteBuffer.allocate(BUFFER_SIZE));
        initialize(transport, engine);

        // client initiates a renegotiation, the broker must run the delegated
        // tasks and send its handshake messages back
        sendFromClient(new byte[] { CLIENT_HELLO });
        assertTrue("broker should answer the client hello", serviceReadUntilClientReceives(transport, 1));
        assertEquals(1, engine.tasksRun);
        assertEquals(HandshakeStatus.NEED_UNWRAP, transport.handshakeStatus);

        sendFromClient(new byte[] { CLIENT_FINISHED });
        assertTrue("broker should finish the renegotiation", serviceReadUntilClientReceives(transport, 2));
        assertEquals(0, engine.pendingHandshakeMessages);
        assertEquals(HandshakeStatus.NOT_HANDSHAKING, transport.handshakeStatus);
        assertTrue(exceptions.isEmpty());
    }

    @Test(timeout = 30000)
    public void testInitTransportKeyUpdatesAreFlushed() throws Exception {
        final ScriptedSSLEngine engine = new ScriptedSSLEngine();
        final AutoInitNioSSLTransport transport = new AutoInitNioSSLTransport(new OpenWireFormat(), brokerChannel.socket());
        initialize(transport, engine);

        // key updates sent before the bytes used to detect the protocol
        byte[] keyUpdates = repeat(KEY_UPDATE, 500);
        byte[] data = "12345678".getBytes("UTF-8");
        byte[] records = new byte[keyUpdates.length + data.length];
        System.arraycopy(keyUpdates, 0, records, 0, keyUpdates.length);
        System.arraycopy(data, 0, records, keyUpdates.length, data.length);
        sendFromClient(records);

        assertTrue("protocol detection bytes should be read", serviceReadUntilDetected(transport));
        assertEquals("12345678", new String(transport.getReadData(), "UTF-8"));
        assertEquals(500, engine.keyUpdates);
        assertEquals(0, engine.pendingHandshakeMessages);
        assertEquals(1, engine.maxPendingHandshakeMessages);
        assertTrue(waitForClientToReceive(500));
        assertTrue(exceptions.isEmpty());
    }

    @Test(timeout = 30000)
    public void testInitTransportRenegotiationWithApplicationData() throws Exception {
        final ScriptedSSLEngine engine = new ScriptedSSLEngine();
        final AutoInitNioSSLTransport transport = new AutoInitNioSSLTransport(new OpenWireFormat(), brokerChannel.socket());
        initialize(transport, engine);

        sendFromClient(new byte[] { CLIENT_HELLO });
        assertTrue("broker should answer the client hello", serviceReadUntilClientReceives(transport, 1));
        assertEquals(HandshakeStatus.NEED_UNWRAP, transport.handshakeStatus);

        // application data sent while the renegotiation is still in progress
        sendFromClient("1234".getBytes("UTF-8"));
        sendFromClient(new byte[] { CLIENT_FINISHED });
        sendFromClient("5678".getBytes("UTF-8"));

        assertTrue("protocol detection bytes should be read", serviceReadUntilDetected(transport));
        assertEquals("12345678", new String(transport.getReadData(), "UTF-8"));
        assertTrue(waitForClientToReceive(2));
        assertEquals(0, engine.pendingHandshakeMessages);
        assertEquals(HandshakeStatus.NOT_HANDSHAKING, transport.handshakeStatus);
        assertTrue(exceptions.isEmpty());
    }

    private void initialize(NIOSSLTransport transport, SSLEngine engine) throws Exception {
        NIOOutputStream outputStream = new NIOOutputStream(brokerChannel);
        outputStream.setEngine(engine);

        Field buffOut = TcpTransport.class.getDeclaredField("buffOut");
        buffOut.setAccessible(true);
        buffOut.set(transport, outputStream);

        transport.channel = brokerChannel;
        transport.sslEngine = engine;
        transport.sslSession = engine.getSession();
        transport.inputBuffer = ByteBuffer.allocate(BUFFER_SIZE);
        transport.handshakeStatus = engine.getHandshakeStatus();
        transport.setTransportListener(new DefaultTransportListener() {
            @Override
            public void onException(IOException error) {
                exceptions.add(error);
            }
        });
    }

    private boolean serviceReadUntilClientReceives(final NIOSSLTransport transport, final int count) throws Exception {
        return Wait.waitFor(new Wait.Condition() {
            @Override
            public boolean isSatisified() throws Exception {
                transport.serviceRead();
                return readFromClient() >= count;
            }
        }, 5000, 1);
    }

    private boolean serviceReadUntilDetected(final AutoInitNioSSLTransport transport) throws Exception {
        return Wait.waitFor(new Wait.Condition() {
            @Override
            public boolean isSatisified() throws Exception {
                transport.serviceRead();
                return transport.getReadSize().get() >= 8;
            }
        }, 5000, 1);
    }

    private boolean waitForClientToReceive(final int count) throws Exception {
        return Wait.waitFor(new Wait.Condition() {
            @Override
            public boolean isSatisified() throws Exception {
                return readFromClient() >= count;
            }
        }, 5000, 1);
    }

    private void sendFromClient(byte[] records) throws IOException {
        ByteBuffer buffer = ByteBuffer.wrap(records);
        while (buffer.hasRemaining()) {
            clientChannel.write(buffer);
        }
    }

    private int readFromClient() throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(BUFFER_SIZE);
        while (clientChannel.read(buffer) > 0) {
            buffer.flip();
            while (buffer.hasRemaining()) {
                assertEquals(HANDSHAKE_MESSAGE, buffer.get());
                clientReceived++;
            }
            buffer.clear();
        }
        return clientReceived;
    }

    private static byte[] repeat(byte value, int count) {
        byte[] result = new byte[count];
        for (int i = 0; i < count; i++) {
            result[i] = value;
        }
        return result;
    }

    /**
     * SSLEngine that reads one byte "records" and keeps track of the handshake
     * messages it still has to send, like a real engine does for KeyUpdates and
     * renegotiations requested by the peer. Any other byte is application data.
     */
    private static class ScriptedSSLEngine extends SSLEngine {

        private final SSLSession session = (SSLSession) Proxy.newProxyInstance(
                AutoNIOSSLTransportHandshakeUpdateTest.class.getClassLoader(), new Class<?>[] { SSLSession.class },
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "getPacketBufferSize":
                        case "getApplicationBufferSize":
                            return BUFFER_SIZE;
                        case "hashCode":
                            return System.identityHashCode(proxy);
                        case "equals":
                            return proxy == args[0];
                        case "toString":
                            return "ScriptedSSLSession";
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                });

        private final Queue<Runnable> tasks = new ArrayDeque<Runnable>();
        private HandshakeStatus handshakeStatus = HandshakeStatus.NOT_HANDSHAKING;
        private boolean renegotiating;

        volatile int pendingHandshakeMessages;
        volatile int maxPendingHandshakeMessages;
        volatile int keyUpdates;
        volatile int tasksRun;

        private void addPendingHandshakeMessage() {
            pendingHandshakeMessages++;
            maxPendingHandshakeMessages = Math.max(maxPendingHandshakeMessages, pendingHandshakeMessages);
        }

        @Override
        public synchronized SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) {
            if (handshakeStatus == HandshakeStatus.NEED_TASK) {
                // nothing is processed until the delegated tasks have been run
                return new SSLEngineResult(Status.OK, handshakeStatus, 0, 0);
            }
            if (!src.hasRemaining()) {
                return new SSLEngineResult(Status.BUFFER_UNDERFLOW, handshakeStatus, 0, 0);
            }

            byte record = src.get();
            switch (record) {
                case KEY_UPDATE:
                    keyUpdates++;
                    addPendingHandshakeMessage();
                    handshakeStatus = HandshakeStatus.NEED_WRAP;
                    return new SSLEngineResult(Status.OK, handshakeStatus, 1, 0);
                case CLIENT_HELLO:
                    renegotiating = true;
                    handshakeStatus = HandshakeStatus.NEED_TASK;
                    tasks.add(new Runnable() {
                        @Override
                        public void run() {
                            synchronized (ScriptedSSLEngine.this) {
                                tasksRun++;
                                addPendingHandshakeMessage();
                                handshakeStatus = HandshakeStatus.NEED_WRAP;
                            }
                        }
                    });
                    return new SSLEngineResult(Status.OK, handshakeStatus, 1, 0);
                case CLIENT_FINISHED:
                    renegotiating = false;
                    addPendingHandshakeMessage();
                    handshakeStatus = HandshakeStatus.NEED_WRAP;
                    return new SSLEngineResult(Status.OK, handshakeStatus, 1, 0);
                default:
                    dsts[offset].put(record);
                    return new SSLEngineResult(Status.OK, handshakeStatus, 1, 1);
            }
        }

        @Override
        public synchronized SSLEngineResult wrap(ByteBuffer[] srcs, int offset, int length, ByteBuffer dst) {
            int produced = 0;
            while (pendingHandshakeMessages > 0 && dst.hasRemaining()) {
                dst.put(HANDSHAKE_MESSAGE);
                pendingHandshakeMessages--;
                produced++;
            }
            if (pendingHandshakeMessages == 0 && handshakeStatus == HandshakeStatus.NEED_WRAP) {
                handshakeStatus = renegotiating ? HandshakeStatus.NEED_UNWRAP : HandshakeStatus.NOT_HANDSHAKING;
            }

            int consumed = 0;
            for (int i = offset; i < offset + length; i++) {
                while (srcs[i].hasRemaining() && dst.hasRemaining()) {
                    dst.put(srcs[i].get());
                    consumed++;
                    produced++;
                }
            }
            return new SSLEngineResult(Status.OK, handshakeStatus, consumed, produced);
        }

        @Override
        public synchronized Runnable getDelegatedTask() {
            return tasks.poll();
        }

        @Override
        public synchronized HandshakeStatus getHandshakeStatus() {
            return handshakeStatus;
        }

        @Override
        public SSLSession getSession() {
            return session;
        }

        @Override
        public void closeInbound() {
        }

        @Override
        public boolean isInboundDone() {
            return false;
        }

        @Override
        public void closeOutbound() {
        }

        @Override
        public boolean isOutboundDone() {
            return false;
        }

        @Override
        public String[] getSupportedCipherSuites() {
            return new String[0];
        }

        @Override
        public String[] getEnabledCipherSuites() {
            return new String[0];
        }

        @Override
        public void setEnabledCipherSuites(String[] suites) {
        }

        @Override
        public String[] getSupportedProtocols() {
            return new String[0];
        }

        @Override
        public String[] getEnabledProtocols() {
            return new String[0];
        }

        @Override
        public void setEnabledProtocols(String[] protocols) {
        }

        @Override
        public void beginHandshake() {
        }

        @Override
        public void setUseClientMode(boolean mode) {
        }

        @Override
        public boolean getUseClientMode() {
            return false;
        }

        @Override
        public void setNeedClientAuth(boolean need) {
        }

        @Override
        public boolean getNeedClientAuth() {
            return false;
        }

        @Override
        public void setWantClientAuth(boolean want) {
        }

        @Override
        public boolean getWantClientAuth() {
            return false;
        }

        @Override
        public void setEnableSessionCreation(boolean flag) {
        }

        @Override
        public boolean getEnableSessionCreation() {
            return false;
        }
    }
}
