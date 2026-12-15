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
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.DefaultBrokerFactory;
import org.apache.activemq.broker.region.group.CachedMessageGroupMapFactory;
import org.apache.activemq.broker.region.group.SimpleMessageGroupMapFactory;
import org.apache.activemq.transport.nio.NIOSSLTransportFactory;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.apache.activemq.util.FactoryFinder.ObjectFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class ValidatingObjectFactoryTest {

    private static final String GROUPS_PATH = "META-INF/services/org/apache/activemq/groups/";
    private static final String TRANSPORT_PATH = "META-INF/services/org/apache/activemq/transport/";
    private static final String ESCAPES = "Provided key escapes the FactoryFinder configured directory";
    private static final String SEPARATORS = "Provided key may not contain path separators";

    private ObjectFactory originalObjectFactory;
    private ObjectFactory unvalidatedObjectFactory;

    @Before
    public void setUp() throws Exception {
        originalObjectFactory = FactoryFinder.getObjectFactory();
        unvalidatedObjectFactory = originalObjectFactory;
        while (unvalidatedObjectFactory instanceof ValidatingObjectFactory) {
            unvalidatedObjectFactory = ((ValidatingObjectFactory) unvalidatedObjectFactory).getDelegate();
        }
    }

    @After
    public void tearDown() throws Exception {
        FactoryFinder.setObjectFactory(originalObjectFactory);
    }

    // "../broker/broker" resolves to a real service file outside of the groups
    // directory, so without validation any FactoryFinder instantiates it
    @Test
    public void testTraversalResolvesWithoutValidation() throws Exception {
        assertEquals(DefaultBrokerFactory.class,
                unvalidatedObjectFactory.create(GROUPS_PATH + "../broker/broker").getClass());
    }

    @Test
    public void testInstalledPathTraversal() throws Exception {
        FactoryFinder.setObjectFactory(unvalidatedObjectFactory);
        ValidatingObjectFactory.install();

        FactoryFinder finder = new FactoryFinder(GROUPS_PATH);
        assertKeyRejected(finder, "../broker/broker", ESCAPES);
        assertKeyRejected(finder, "../broker/broker?foo=bar", ESCAPES);
        assertKeyRejected(finder, "..", ESCAPES);
        assertKeyRejected(finder, "./simple", ESCAPES);
        assertKeyRejected(finder, "/simple", ESCAPES);
        assertKeyRejected(new FactoryFinder(TRANSPORT_PATH), "../groups/simple", ESCAPES);
        assertKeyRejected(new FactoryFinder(TRANSPORT_PATH), "../../../../../../../etc/passwd", ESCAPES);
    }

    // test backslashes as well
    @Test
    public void testInstalledPathTraversalBackslash() throws Exception {
        FactoryFinder.setObjectFactory(unvalidatedObjectFactory);
        ValidatingObjectFactory.install();

        assertKeyRejected(new FactoryFinder(GROUPS_PATH), "..\\broker\\broker", SEPARATORS);
        assertKeyRejected(new FactoryFinder(GROUPS_PATH), "simple\\", SEPARATORS);
    }

    @Test
    public void testInstalledValidKeys() throws Exception {
        FactoryFinder.setObjectFactory(unvalidatedObjectFactory);
        ValidatingObjectFactory.install();

        assertEquals(SimpleMessageGroupMapFactory.class,
                new FactoryFinder(GROUPS_PATH).newInstance("simple").getClass());
        assertEquals(CachedMessageGroupMapFactory.class,
                new FactoryFinder(GROUPS_PATH).newInstance("cached").getClass());
        assertEquals(TcpTransportFactory.class,
                new FactoryFinder(TRANSPORT_PATH).newInstance("tcp").getClass());
        assertEquals(NIOSSLTransportFactory.class,
                new FactoryFinder(TRANSPORT_PATH).newInstance("nio+ssl").getClass());
    }

    @Test
    public void testInstallIsIdempotent() throws Exception {
        FactoryFinder.setObjectFactory(unvalidatedObjectFactory);

        ValidatingObjectFactory.install();
        ObjectFactory installed = FactoryFinder.getObjectFactory();
        assertTrue(installed instanceof ValidatingObjectFactory);
        assertSame(unvalidatedObjectFactory, ((ValidatingObjectFactory) installed).getDelegate());

        ValidatingObjectFactory.install();
        assertSame(installed, FactoryFinder.getObjectFactory());
        assertFalse(((ValidatingObjectFactory) installed).getDelegate() instanceof ValidatingObjectFactory);
    }

    @Test
    public void testCreateRejectsInvalidPaths() throws Exception {
        ValidatingObjectFactory factory = new ValidatingObjectFactory(unvalidatedObjectFactory);
        assertEquals(SimpleMessageGroupMapFactory.class, factory.create(GROUPS_PATH + "simple").getClass());

        assertPathRejected(factory, GROUPS_PATH + "../broker/broker", ESCAPES);
        assertPathRejected(factory, GROUPS_PATH + "./simple", ESCAPES);
        assertPathRejected(factory, GROUPS_PATH + "/simple", ESCAPES);
        assertPathRejected(factory, "/" + GROUPS_PATH + "simple", ESCAPES);
        assertPathRejected(factory, GROUPS_PATH + "..\\broker\\broker", SEPARATORS);
        try {
            factory.create(null);
            fail("null path should not be allowed");
        } catch (InstantiationException expected) {
        }
    }

    // the broker protects all FactoryFinders of the JVM it runs in
    @Test
    public void testBrokerServiceInstalls() throws Exception {
        Class.forName(BrokerService.class.getName(), true, getClass().getClassLoader());
        assertTrue(FactoryFinder.getObjectFactory() instanceof ValidatingObjectFactory);
        assertKeyRejected(new FactoryFinder(GROUPS_PATH), "../broker/broker", ESCAPES);
    }

    private static void assertKeyRejected(FactoryFinder finder, String key, String message) throws Exception {
        try {
            Object instance = finder.newInstance(key);
            fail("key should not be allowed: " + key + " created " + instance);
        } catch (InstantiationException e) {
            assertEquals(message, e.getMessage());
        }
    }

    private static void assertPathRejected(ObjectFactory factory, String path, String message) throws Exception {
        try {
            Object instance = factory.create(path);
            fail("path should not be allowed: " + path + " created " + instance);
        } catch (InstantiationException e) {
            assertEquals(message, e.getMessage());
        }
    }
}
