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
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Objects;

/**
 * A {@link FactoryFinder} used by the broker that only creates instances for keys
 * which resolve to a service file inside of the configured directory and that
 * verifies any created instance is of the required type.
 *
 * @see <a href="https://www.cve.org/CVERecord?id=CVE-2026-33227">CVE-2026-33227</a>
 */
public final class ValidatingFactoryFinder<T> {

    private final String path;
    private final Class<T> requiredType;
    private final FactoryFinder factoryFinder;

    /**
     * @param path The path to search for impls
     * @param requiredType Required type that any impl must implement
     */
    public ValidatingFactoryFinder(String path, Class<T> requiredType) {
        this.path = Objects.requireNonNull(path);
        this.requiredType = Objects.requireNonNull(requiredType);
        this.factoryFinder = new FactoryFinder(path);
    }

    /**
     * Creates a new instance of the given key
     *
     * @param key is the key to add to the path to find a text file containing
     *                the factory name
     * @return a newly created instance
     */
    public T newInstance(String key) throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException {
        validateKey(path, key);
        return validateInstance(factoryFinder.newInstance(key), requiredType);
    }

    /**
     * Validates that the given key does not contain any path separators and,
     * once resolved against the given base path, stays within that directory.
     *
     * @param path the base path of the FactoryFinder
     * @param key the key that is appended to the base path
     * @throws InstantiationException if the key is not allowed
     */
    public static void validateKey(final String path, final String key) throws InstantiationException {
        // Validate the key has no path separators
        if (containsPathSeparators(key)) {
            throw new InstantiationException("Provided key may not contain path separators");
        }

        // Normalize the base path with the given key. This
        // will resolve/remove any relative ".." sections of the path.
        // Example: "/dir1/dir2/dir3/../file" becomes "/dir1/dir2/file"
        final Path resolvedPath = Paths.get(path).resolve(key).normalize();

        // Validate the resolved path is still within the original defined
        // root path and throw an error of it is not.
        if (!resolvedPath.startsWith(path)) {
            throw new InstantiationException("Provided key escapes the FactoryFinder configured directory");
        }
    }

    /**
     * Validates a full service path (base path plus key), as handed to a
     * {@link FactoryFinder.ObjectFactory}, does not traverse out of its directory.
     * The path may not contain backslashes, may not be absolute and may not
     * contain empty, "." or ".." segments.
     *
     * @param path the full service path
     * @throws InstantiationException if the path is not allowed
     */
    public static void validatePath(final String path) throws InstantiationException {
        if (path == null) {
            throw new InstantiationException("Provided key may not be null");
        }
        if (path.indexOf('\\') >= 0) {
            throw new InstantiationException("Provided key may not contain path separators");
        }
        // a leading "/" or a "//" shows up as an empty segment, a trailing "/" is dropped by split
        for (String segment : path.split("/")) {
            if (segment.isEmpty() || ".".equals(segment) || "..".equals(segment)) {
                throw new InstantiationException("Provided key escapes the FactoryFinder configured directory");
            }
        }
    }

    public static boolean containsPathSeparators(String str) {
        // Check for forward and backslash
        return str.contains("/") || str.contains("\\");
    }

    static <T> T validateInstance(Object instance, Class<T> requiredType) throws InstantiationException {
        // Validate the created object is of the right type. Generics are erased
        // so this is an extra safety check instead of failing later on a cast
        if (instance != null && !requiredType.isInstance(instance)) {
            throw new InstantiationException("Class " + instance.getClass() + " is not assignable to " + requiredType);
        }
        return requiredType.cast(instance);
    }

    Class<T> getRequiredType() {
        return requiredType;
    }
}
