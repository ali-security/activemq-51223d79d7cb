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
package org.apache.activemq.util.osgi;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.fail;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Collections;

import org.apache.activemq.broker.region.group.SimpleMessageGroupMapFactory;
import org.apache.activemq.util.FactoryFinder;
import org.apache.activemq.util.FactoryFinder.ObjectFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.osgi.framework.Bundle;
import org.osgi.framework.BundleContext;
import org.osgi.framework.wiring.BundleWiring;

public class ActivatorTest {

    private static final String GROUPS_PATH = "META-INF/services/org/apache/activemq/groups/";

    private final ClassLoader classLoader = ActivatorTest.class.getClassLoader();
    private ObjectFactory originalObjectFactory;
    private BundleContext bundleContext;
    private Activator activator;

    @Before
    public void setUp() throws Exception {
        originalObjectFactory = FactoryFinder.getObjectFactory();

        // a single "bundle" that serves resources and classes from the test classpath
        final Bundle bundle = proxy(Bundle.class, new InvocationHandler() {
            @Override
            public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                switch (method.getName()) {
                    case "getBundleId":
                        return 1L;
                    case "getState":
                        return Bundle.ACTIVE;
                    case "getResource":
                        return classLoader.getResource((String) args[0]);
                    case "loadClass":
                        return classLoader.loadClass((String) args[0]);
                    case "adapt":
                        return proxy(BundleWiring.class, new InvocationHandler() {
                            @Override
                            public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                                if ("getCapabilities".equals(method.getName())) {
                                    return Collections.emptyList();
                                }
                                return defaultValue(proxy, method, args);
                            }
                        });
                    default:
                        return defaultValue(proxy, method, args);
                }
            }
        });

        bundleContext = proxy(BundleContext.class, new InvocationHandler() {
            @Override
            public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                switch (method.getName()) {
                    case "getBundle":
                        return bundle;
                    case "getBundles":
                        return new Bundle[] {bundle};
                    default:
                        return defaultValue(proxy, method, args);
                }
            }
        });

        activator = new Activator();
        activator.start(bundleContext);
        assertSame(activator, FactoryFinder.getObjectFactory());
    }

    @After
    public void tearDown() throws Exception {
        try {
            if (activator != null) {
                activator.stop(bundleContext);
            }
        } finally {
            FactoryFinder.setObjectFactory(originalObjectFactory);
        }
    }

    @Test
    public void testCreate() throws Exception {
        assertEquals(SimpleMessageGroupMapFactory.class, activator.create(GROUPS_PATH + "simple").getClass());
        assertEquals(SimpleMessageGroupMapFactory.class,
                new FactoryFinder(GROUPS_PATH).newInstance("simple").getClass());
    }

    // "../broker/broker" resolves to a real service file outside of the groups
    // directory and must not be instantiated
    @Test
    public void testPathTraversal() throws Exception {
        assertPathRejected(GROUPS_PATH + "../broker/broker",
                "Provided key escapes the FactoryFinder configured directory");

        // every FactoryFinder uses the Activator as its ObjectFactory in OSGi
        try {
            new FactoryFinder(GROUPS_PATH).newInstance("../broker/broker");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key escapes the FactoryFinder configured directory", e.getMessage());
        }
    }

    @Test
    public void testPathTraversal2() throws Exception {
        assertPathRejected(GROUPS_PATH + "..", "Provided key escapes the FactoryFinder configured directory");
    }

    // test backslashes as well
    @Test
    public void testPathTraversal3() throws Exception {
        assertPathRejected(GROUPS_PATH + "..\\broker\\broker", "Provided key may not contain path separators");
    }

    private void assertPathRejected(String path, String message) throws Exception {
        try {
            activator.create(path);
            fail("should have failed instantiation: " + path);
        } catch (InstantiationException e) {
            assertEquals(message, e.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return (T) Proxy.newProxyInstance(ActivatorTest.class.getClassLoader(), new Class<?>[] {type}, handler);
    }

    private static Object defaultValue(Object proxy, Method method, Object[] args) {
        switch (method.getName()) {
            case "equals":
                return proxy == args[0];
            case "hashCode":
                return System.identityHashCode(proxy);
            case "toString":
                return method.getDeclaringClass().getSimpleName() + "@" + System.identityHashCode(proxy);
            default:
                break;
        }
        Class<?> returnType = method.getReturnType();
        if (returnType == boolean.class) {
            return false;
        } else if (returnType == int.class) {
            return 0;
        } else if (returnType == long.class) {
            return 0L;
        }
        return null;
    }
}
