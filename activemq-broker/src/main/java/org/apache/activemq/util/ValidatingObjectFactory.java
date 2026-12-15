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

import java.io.IOException;
import java.util.Objects;

/**
 * A {@link FactoryFinder.ObjectFactory} that validates the full service path
 * (base path plus key) of every lookup before handing it to the wrapped
 * {@link FactoryFinder.ObjectFactory}. Every {@link FactoryFinder} instance in
 * the JVM resolves its keys through the shared object factory, so once
 * {@link #install()} has run keys that traverse out of the configured service
 * directory (for example a STOMP "transformation" header of "../foo") are
 * rejected for all of them.
 *
 * @see <a href="https://www.cve.org/CVERecord?id=CVE-2026-33227">CVE-2026-33227</a>
 */
public final class ValidatingObjectFactory implements FactoryFinder.ObjectFactory {

    private final FactoryFinder.ObjectFactory delegate;

    /**
     * @param delegate the object factory that creates the instances of valid paths
     */
    public ValidatingObjectFactory(FactoryFinder.ObjectFactory delegate) {
        this.delegate = Objects.requireNonNull(delegate);
    }

    @Override
    public Object create(String path) throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException {
        // validate before using the path for anything
        ValidatingFactoryFinder.validatePath(path);
        return delegate.create(path);
    }

    /**
     * @return the object factory that creates the instances of valid paths
     */
    public FactoryFinder.ObjectFactory getDelegate() {
        return delegate;
    }

    /**
     * Wraps the object factory currently used by all {@link FactoryFinder}
     * instances with a {@link ValidatingObjectFactory}. Calling this more than
     * once has no further effect.
     */
    public static synchronized void install() {
        FactoryFinder.ObjectFactory current = FactoryFinder.getObjectFactory();
        if (current != null && !(current instanceof ValidatingObjectFactory)) {
            FactoryFinder.setObjectFactory(new ValidatingObjectFactory(current));
        }
    }
}
