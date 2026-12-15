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
package org.apache.activemq.transport.auto;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.net.URI;

import javax.net.ServerSocketFactory;

import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class AutoTcpTransportServerTest {

    private AutoTcpTransportServer server;

    @Before
    public void setUp() throws Exception {
        // the server is never bound, only its factory lookups are used
        server = new AutoTcpTransportServer(new TcpTransportFactory(), new URI("auto://localhost:0"),
                ServerSocketFactory.getDefault(), null, null);
    }

    @After
    public void tearDown() throws Exception {
        if (server != null) {
            server.stop();
        }
    }

    @Test
    public void testFindFactories() throws Exception {
        assertEquals(TcpTransportFactory.class, server.findTransportFactory("tcp", null).getClass());
        assertEquals(OpenWireFormatFactory.class, server.findWireFormatFactory("default", null).getClass());
    }

    // "../groups/simple" and "../broker/broker" resolve to real service files
    // outside of the configured directories and must not be instantiated
    @Test
    public void testPathTraversal() throws Exception {
        assertTransportFactoryRejected("../groups/simple", "Provided key may not contain path separators");
        assertWireFormatFactoryRejected("../broker/broker", "Provided key may not contain path separators");
        assertTransportFactoryRejected("../wireformat/default", "Provided key may not contain path separators");
        assertWireFormatFactoryRejected("../transport/tcp", "Provided key may not contain path separators");
    }

    @Test
    public void testPathTraversal2() throws Exception {
        assertTransportFactoryRejected("..", "Provided key escapes the FactoryFinder configured directory");
        assertWireFormatFactoryRejected("..", "Provided key escapes the FactoryFinder configured directory");
    }

    // test backslashes as well
    @Test
    public void testPathTraversal3() throws Exception {
        assertTransportFactoryRejected("..\\wireformat\\default", "Provided key may not contain path separators");
        assertWireFormatFactoryRejected("..\\transport\\tcp", "Provided key may not contain path separators");
    }

    private void assertTransportFactoryRejected(String scheme, String message) {
        try {
            server.findTransportFactory(scheme, null);
            fail("should have failed to load: " + scheme);
        } catch (IOException e) {
            assertRejected(e, message);
        }
    }

    private void assertWireFormatFactoryRejected(String scheme, String message) {
        try {
            server.findWireFormatFactory(scheme, null);
            fail("should have failed to load: " + scheme);
        } catch (IOException e) {
            assertRejected(e, message);
        }
    }

    private static void assertRejected(IOException e, String message) {
        Throwable rootCause = e.getCause();
        assertNotNull(rootCause);
        assertTrue("unexpected cause: " + rootCause, rootCause instanceof InstantiationException);
        assertEquals(message, rootCause.getMessage());
    }
}
