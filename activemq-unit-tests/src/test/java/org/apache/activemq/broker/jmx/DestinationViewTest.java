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
package org.apache.activemq.broker.jmx;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

import javax.management.ObjectName;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.region.Destination;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.command.ActiveMQQueue;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Verifies that {@link DestinationView#sendTextMessage} only connects to the
 * broker's own VM connector and that a broker name which embeds a VM transport
 * xbean brokerConfig binding can never cause a Spring XML context to be loaded.
 */
public class DestinationViewTest {

    private static final String BROKER_NAME = "destinationViewTest";
    private static final String QUEUE_NAME = "DestinationViewTest.queue";

    @Rule
    public TemporaryFolder tempFolder = new TemporaryFolder();

    private BrokerService brokerService;
    private File marker;
    private File maliciousConfig;

    @Before
    public void setUp() throws Exception {
        // Spring XML whose singleton creation leaves a marker file behind; it is
        // instantiated before XBeanBrokerFactory looks for a BrokerService bean
        marker = new File(tempFolder.getRoot(), "pwned");
        maliciousConfig = tempFolder.newFile("evil.xml");
        String xml = "<beans xmlns=\"http://www.springframework.org/schema/beans\"\n"
            + "       xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\"\n"
            + "       xsi:schemaLocation=\"http://www.springframework.org/schema/beans"
            + " http://www.springframework.org/schema/beans/spring-beans.xsd\">\n"
            + "  <bean id=\"pwned\" class=\"java.io.FileOutputStream\">\n"
            + "    <constructor-arg type=\"java.lang.String\" value=\"" + marker.getAbsolutePath() + "\"/>\n"
            + "  </bean>\n"
            + "</beans>\n";
        Files.write(maliciousConfig.toPath(), xml.getBytes(StandardCharsets.UTF_8));

        brokerService = new BrokerService();
        brokerService.setBrokerName(BROKER_NAME);
        brokerService.setPersistent(false);
        brokerService.setUseJmx(true);
        brokerService.getManagementContext().setCreateConnector(false);
        brokerService.start();
        brokerService.waitUntilStarted();
    }

    @After
    public void tearDown() throws Exception {
        if (brokerService != null) {
            brokerService.stop();
            brokerService.waitUntilStopped();
        }
    }

    private String maliciousBrokerName() {
        return "evil?brokerConfig=xbean:" + maliciousConfig.toURI();
    }

    @Test(timeout = 60000)
    public void testSendTextMessageDoesNotBuildVmUrlFromBrokerName() throws Exception {
        Destination queue = brokerService.getDestination(new ActiveMQQueue(QUEUE_NAME));

        // A region broker reporting a name that carries a VM transport
        // brokerConfig binding to an attacker supplied Spring XML context
        ManagedRegionBroker broker = mock(ManagedRegionBroker.class);
        when(broker.getBrokerName()).thenReturn(maliciousBrokerName());
        when(broker.getVmConnectorURI()).thenReturn(brokerService.getVmConnectorURI());

        DestinationView view = new DestinationView(broker, queue);
        String messageId;
        try {
            messageId = view.sendTextMessage("hello", null, null);
        } finally {
            assertFalse("Spring XML referenced by the broker name must not be loaded", marker.exists());
        }

        assertNotNull(messageId);
        assertEquals(1, queue.getDestinationStatistics().getMessages().getCount());
    }

    @Test(timeout = 60000)
    public void testRegionBrokerNameCannotBypassBrokerServiceValidation() throws Exception {
        RegionBroker regionBroker = (RegionBroker) brokerService.getRegionBroker();

        // The region broker name is fixed from the validated BrokerService name
        // on creation and cannot be replaced afterwards
        for (Method method : RegionBroker.class.getMethods()) {
            assertFalse("RegionBroker must not allow its broker name to be replaced",
                "setBrokerName".equals(method.getName()));
        }
        assertEquals(brokerService.getBrokerName(), regionBroker.getBrokerName());

        brokerService.getAdminView().addQueue(QUEUE_NAME);
        ObjectName queueViewName = new ObjectName("org.apache.activemq:type=Broker,brokerName=" + BROKER_NAME
            + ",destinationType=Queue,destinationName=" + QUEUE_NAME);
        QueueViewMBean queueView = (QueueViewMBean) brokerService.getManagementContext()
            .newProxyInstance(queueViewName, QueueViewMBean.class, true);

        assertNotNull(queueView.sendTextMessage("hello", null, null));
        assertEquals(1, queueView.getQueueSize());
        assertFalse(marker.exists());
    }

    @Test
    public void testBrokerNameWithVmTransportOptionsIsSanitized() throws Exception {
        BrokerService service = new BrokerService();
        service.setBrokerName(maliciousBrokerName());

        String name = service.getBrokerName();
        assertFalse(name.contains("?"));
        assertFalse(name.contains("="));
        assertFalse(name.contains("/"));
        assertEquals("vm://" + name, service.getVmConnectorURI().toString());
    }
}
