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
package org.apache.activemq.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;

import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.tcp.SslTransportFactory;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.apache.activemq.wireformat.WireFormatFactory;
import org.junit.Test;

public class ValidatingFactoryFinderTest {

    private static final String TRANSPORT_FACTORY_PATH = "META-INF/services/org/apache/activemq/transport/";
    private static final String WIREFORMAT_FACTORY_PATH = "META-INF/services/org/apache/activemq/wireformat/";

    // Test path traversal attempts will throw an error
    @Test
    public void testPathTraversal() throws Exception {
        ValidatingFactoryFinder<TransportFactory> finder
                = new ValidatingFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance("../../tcp");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not contain path separators",
                    e.getMessage());
        }
    }

    // Test path traversal attempts will throw an error
    @Test
    public void testPathTraversal2() throws Exception {
        ValidatingFactoryFinder<TransportFactory> finder
                = new ValidatingFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance("..");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key escapes the FactoryFinder configured directory",
                    e.getMessage());
        }
    }

    @Test
    public void testPathTraversal3() throws Exception {
        ValidatingFactoryFinder<TransportFactory> finder
                = new ValidatingFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        // test backslashes as well
        try {
            finder.newInstance("..\\..\\tcp");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not contain path separators",
                    e.getMessage());
        }
    }

    // A key traversing into a sibling service directory resolves to a real
    // service file, so it must be rejected before anything is instantiated
    @Test
    public void testPathTraversalToSiblingDirectory() throws Exception {
        ValidatingFactoryFinder<TransportFactory> finder
                = new ValidatingFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance("../groups/simple");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not contain path separators",
                    e.getMessage());
        }
    }

    // Verify interface check works to at least verify that
    // any classes loaded will implement/extend the required type
    @Test
    public void testInterfaceMismatch() throws Exception {
        // use wrong interface type, WIREFORMAT_FACTORY_PATH should be of type WireFormatFactory
        // and not TransportFactory
        ValidatingFactoryFinder<TransportFactory> factory
                = new ValidatingFactoryFinder<>(WIREFORMAT_FACTORY_PATH, TransportFactory.class);
        assertEquals(TransportFactory.class, factory.getRequiredType());
        // This is a valid impl in the wireformat directory, but it isn't a TransportFactory type
        try {
            factory.newInstance("default");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("OpenWireFormatFactory is not assignable to class " +
                    TransportFactory.class.getName()));
        }
    }

    @Test
    public void testValidKeys() throws Exception {
        ValidatingFactoryFinder<TransportFactory> finder
                = new ValidatingFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);
        assertEquals(TransportFactory.class, finder.getRequiredType());
        assertEquals(TcpTransportFactory.class, finder.newInstance("tcp").getClass());
        assertEquals(SslTransportFactory.class, finder.newInstance("ssl").getClass());

        ValidatingFactoryFinder<WireFormatFactory> wireFormatFinder
                = new ValidatingFactoryFinder<>(WIREFORMAT_FACTORY_PATH, WireFormatFactory.class);
        assertEquals(OpenWireFormatFactory.class, wireFormatFinder.newInstance("default").getClass());

        try {
            // abc is a valid key but we should not be able to find it
            finder.newInstance("abc");
            fail("should have failed instantiation");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("Could not find factory class for resource"));
        }
    }

    @Test
    public void testValidateKey() throws Exception {
        ValidatingFactoryFinder.validateKey(TRANSPORT_FACTORY_PATH, "tcp");
        ValidatingFactoryFinder.validateKey(TRANSPORT_FACTORY_PATH, "nio+ssl");

        assertInvalidKey("../../tcp", "Provided key may not contain path separators");
        assertInvalidKey("..\\..\\tcp", "Provided key may not contain path separators");
        assertInvalidKey("/tcp", "Provided key may not contain path separators");
        assertInvalidKey("sub/tcp", "Provided key may not contain path separators");
        assertInvalidKey("..", "Provided key escapes the FactoryFinder configured directory");
    }

    @Test
    public void testContainsPathSeparators() {
        assertFalse(ValidatingFactoryFinder.containsPathSeparators("tcp"));
        assertFalse(ValidatingFactoryFinder.containsPathSeparators(".."));
        assertTrue(ValidatingFactoryFinder.containsPathSeparators("../tcp"));
        assertTrue(ValidatingFactoryFinder.containsPathSeparators("..\\tcp"));
    }

    // Full service paths, as handed to an ObjectFactory, may not traverse
    @Test
    public void testValidatePath() throws Exception {
        ValidatingFactoryFinder.validatePath(TRANSPORT_FACTORY_PATH + "tcp");
        ValidatingFactoryFinder.validatePath(TRANSPORT_FACTORY_PATH + "nio+ssl");
        ValidatingFactoryFinder.validatePath(TRANSPORT_FACTORY_PATH + "discoveryagent/multicast");

        assertInvalidPath(TRANSPORT_FACTORY_PATH + "../wireformat/default",
                "Provided key escapes the FactoryFinder configured directory");
        assertInvalidPath(TRANSPORT_FACTORY_PATH + "../../../../../../etc/passwd",
                "Provided key escapes the FactoryFinder configured directory");
        assertInvalidPath(TRANSPORT_FACTORY_PATH + "..",
                "Provided key escapes the FactoryFinder configured directory");
        assertInvalidPath(TRANSPORT_FACTORY_PATH + "..\\wireformat\\default",
                "Provided key may not contain path separators");
        assertInvalidPath(TRANSPORT_FACTORY_PATH + "./tcp",
                "Provided key escapes the FactoryFinder configured directory");
        assertInvalidPath(TRANSPORT_FACTORY_PATH + "/tcp",
                "Provided key escapes the FactoryFinder configured directory");
        assertInvalidPath("/" + TRANSPORT_FACTORY_PATH + "tcp",
                "Provided key escapes the FactoryFinder configured directory");
        assertInvalidPath(null, "Provided key may not be null");
    }

    private static void assertInvalidKey(String key, String message) {
        try {
            ValidatingFactoryFinder.validateKey(TRANSPORT_FACTORY_PATH, key);
            fail("key should not be allowed: " + key);
        } catch (InstantiationException e) {
            assertEquals(message, e.getMessage());
        }
    }

    private static void assertInvalidPath(String path, String message) {
        try {
            ValidatingFactoryFinder.validatePath(path);
            fail("path should not be allowed: " + path);
        } catch (InstantiationException e) {
            assertEquals(message, e.getMessage());
        }
    }
}
