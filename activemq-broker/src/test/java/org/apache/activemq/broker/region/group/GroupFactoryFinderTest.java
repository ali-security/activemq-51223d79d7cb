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
package org.apache.activemq.broker.region.group;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;

import org.junit.Test;

public class GroupFactoryFinderTest {

    @Test
    public void testDefaultFactories() throws Exception {
        assertEquals(SimpleMessageGroupMapFactory.class,
                GroupFactoryFinder.createMessageGroupMapFactory("simple").getClass());
        assertEquals(MessageGroupHashBucketFactory.class,
                GroupFactoryFinder.createMessageGroupMapFactory("bucket").getClass());

        MessageGroupMapFactory factory = GroupFactoryFinder.createMessageGroupMapFactory("cached?cacheSize=10");
        assertEquals(CachedMessageGroupMapFactory.class, factory.getClass());
        assertEquals(10, ((CachedMessageGroupMapFactory) factory).getCacheSize());
    }

    // "../broker/broker" resolves to a real service file outside of the groups
    // directory and must not be instantiated
    @Test
    public void testPathTraversal() throws Exception {
        assertFactoryRejected("../broker/broker", "Provided key may not contain path separators");
        assertFactoryRejected("../broker/broker?foo=bar", "Provided key may not contain path separators");
    }

    @Test
    public void testPathTraversal2() throws Exception {
        assertFactoryRejected("..", "Provided key escapes the FactoryFinder configured directory");
        assertFactoryRejected("..?cacheSize=10", "Provided key escapes the FactoryFinder configured directory");
    }

    // test backslashes as well
    @Test
    public void testPathTraversal3() throws Exception {
        assertFactoryRejected("..\\broker\\broker", "Provided key may not contain path separators");
    }

    private static void assertFactoryRejected(String type, String message) {
        try {
            GroupFactoryFinder.createMessageGroupMapFactory(type);
            fail("should have failed to load: " + type);
        } catch (IOException e) {
            Throwable rootCause = e.getCause();
            assertNotNull(rootCause);
            assertTrue("unexpected cause: " + rootCause, rootCause instanceof InstantiationException);
            assertEquals(message, rootCause.getMessage());
        }
    }
}
