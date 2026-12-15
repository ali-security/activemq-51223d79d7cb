/*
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
package org.apache.activemq.transport.stomp;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;

import java.io.IOException;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.transport.stomp.StompTest.TestTranslator;
import org.apache.activemq.util.FactoryFinder;
import org.junit.BeforeClass;
import org.junit.Test;

public class ProtocolConverterTest {

    private static final String FRAME_TRANSLATOR_PATH = "META-INF/services/org/apache/activemq/transport/frametranslator/";

    private final StompTransport transport = mock(StompTransport.class);

    // STOMP connections only exist inside of a broker, loading the broker
    // installs the validation of the FactoryFinder service paths
    @BeforeClass
    public static void setUpClass() throws Exception {
        Class.forName(BrokerService.class.getName());
    }

    @Test
    public void testLoadMissingTranslator() throws Exception {
        ProtocolConverter converter = new ProtocolConverter(transport, null);

        // Should fallback to default
        assertEquals(LegacyFrameTranslator.class, converter.findTranslator("abc").getClass());

        try {
            new FactoryFinder(FRAME_TRANSLATOR_PATH).newInstance("abc");
            fail("should have failed");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("Could not find factory class for resource"));
        }
    }

    @Test
    public void testDefaultTranslators() throws Exception {
        ProtocolConverter converter = new ProtocolConverter(transport, null);
        assertEquals(JmsFrameTranslator.class, converter.findTranslator("jms-json").getClass());
        assertEquals(JmsFrameTranslator.class, converter.findTranslator("jms-xml").getClass());
        assertEquals(JmsFrameTranslator.class, converter.findTranslator("jms-byte").getClass());
        assertEquals(JmsFrameTranslator.class, converter.findTranslator("jms-map-json").getClass());
        // our custom is also allowed
        assertEquals(TestTranslator.class, converter.findTranslator("stomp-test").getClass());
    }

    @Test
    public void testMissingInterface() throws Exception {
        ProtocolConverter converter = new ProtocolConverter(transport, null);

        // fallback
        assertEquals(LegacyFrameTranslator.class, converter.findTranslator("stomp-test-invalid").getClass());
    }

    // "../stomp-test" resolves to a real service file, for a TestTranslator,
    // outside of the frametranslator directory
    @Test
    public void testPathTraversal() throws Exception {
        ProtocolConverter converter = new ProtocolConverter(transport, null);

        assertKeyRejected("../stomp-test", "Provided key escapes the FactoryFinder configured directory");
        assertKeyRejected("..", "Provided key escapes the FactoryFinder configured directory");
        assertKeyRejected("..\\stomp-test", "Provided key may not contain path separators");

        // fallback
        assertEquals(LegacyFrameTranslator.class, converter.findTranslator("../stomp-test").getClass());
        assertEquals(LegacyFrameTranslator.class, converter.findTranslator("..").getClass());
        assertEquals(LegacyFrameTranslator.class, converter.findTranslator("..\\stomp-test").getClass());
        assertEquals(LegacyFrameTranslator.class, converter.findTranslator("./stomp-test").getClass());
        assertEquals(LegacyFrameTranslator.class, converter.findTranslator("../frametranslator/stomp-test").getClass());
    }

    private static void assertKeyRejected(String key, String message) throws Exception {
        try {
            Object translator = new FactoryFinder(FRAME_TRANSLATOR_PATH).newInstance(key);
            fail("should have failed: " + key + " created " + translator);
        } catch (InstantiationException e) {
            assertEquals(message, e.getMessage());
        }
    }

    // don't implement the correct interface
    public static class BadTranslator {

    }
}
