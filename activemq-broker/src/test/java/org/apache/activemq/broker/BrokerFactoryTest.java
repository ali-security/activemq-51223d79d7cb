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
package org.apache.activemq.broker;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;

import org.junit.Test;

public class BrokerFactoryTest {

    @Test
    public void testCreateBrokerFactoryHandler() throws Exception {
        assertEquals(DefaultBrokerFactory.class, BrokerFactory.createBrokerFactoryHandler("broker").getClass());
        assertEquals(PropertiesBrokerFactory.class, BrokerFactory.createBrokerFactoryHandler("properties").getClass());
    }

    // "../groups/simple" resolves to a real service file outside of the broker
    // factory directory and must not be instantiated
    @Test
    public void testPathTraversal() throws Exception {
        assertHandlerRejected("../groups/simple", "Provided key may not contain path separators");
        assertHandlerRejected("../../transport/tcp", "Provided key may not contain path separators");
    }

    @Test
    public void testPathTraversal2() throws Exception {
        assertHandlerRejected("..", "Provided key escapes the FactoryFinder configured directory");
    }

    // test backslashes as well
    @Test
    public void testPathTraversal3() throws Exception {
        assertHandlerRejected("..\\groups\\simple", "Provided key may not contain path separators");
    }

    @Test
    public void testMissingHandler() throws Exception {
        try {
            BrokerFactory.createBrokerFactoryHandler("abc");
            fail("should have failed");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("Could not find factory class for resource"));
        }
    }

    private static void assertHandlerRejected(String type, String message) {
        try {
            BrokerFactory.createBrokerFactoryHandler(type);
            fail("should have failed to load: " + type);
        } catch (IOException e) {
            Throwable rootCause = e.getCause();
            assertNotNull(rootCause);
            assertTrue("unexpected cause: " + rootCause, rootCause instanceof InstantiationException);
            assertEquals(message, rootCause.getMessage());
        }
    }
}
