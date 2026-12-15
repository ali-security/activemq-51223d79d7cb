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
package org.apache.activemq.util;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;

import javax.jms.JMSException;

import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQStreamMessage;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.command.Message;
import org.apache.activemq.filter.MessageEvaluationContext;

/**
 * Validates the marshalled form of message properties and message bodies before the
 * broker lets the client marshalling code unmarshal them.
 * <p>
 * The unmarshalling code trusts the sizes encoded in the data and allocates maps, lists,
 * arrays and strings of that size up front, so a crafted message with a huge size value
 * can exhaust the broker heap. A marshalled value can never be larger than the bytes that
 * remain in its buffer, so any declared size larger than the remaining data means the
 * message is corrupt. This class walks the encoded structure without allocating anything
 * for the values and throws an {@link UnmarshalEOFException} when such a size, an unknown
 * type or a nesting deeper than {@link #MAX_UNMARSHAL_DEPTH} is found.
 * <p>
 * Compressed message bodies are not validated.
 *
 * @see <a href="https://www.cve.org/CVERecord?id=CVE-2026-53917">CVE-2026-53917</a>
 */
public final class MarshalledMessageValidator {

    /**
     * The maximum depth of nested maps and lists accepted in marshalled data.
     */
    public static final int MAX_UNMARSHAL_DEPTH = Byte.MAX_VALUE;

    private static final String XPATH = "XPATH";

    private MarshalledMessageValidator() {
    }

    /**
     * Validates the marshalled properties and the marshalled body of the message.
     *
     * @param message the message to validate, may be null
     * @throws UnmarshalEOFException if the marshalled state of the message is corrupt
     */
    public static void validate(Message message) throws IOException {
        validateProperties(message);
        validateContent(message);
    }

    /**
     * Validates the marshalled properties of the message, if it has any.
     *
     * @param message the message to validate, may be null
     * @throws UnmarshalEOFException if the marshalled properties are corrupt
     */
    public static void validateProperties(Message message) throws IOException {
        if (message != null) {
            ByteSequence marshalledProperties = message.getMarshalledProperties();
            if (marshalledProperties != null) {
                validatePrimitiveMap(marshalledProperties);
            }
        }
    }

    /**
     * Validates the marshalled body of text, map and stream messages. Other message
     * types are read with the actual body length and are not validated.
     *
     * @param message the message to validate, may be null
     * @throws UnmarshalEOFException if the marshalled body is corrupt
     */
    public static void validateContent(Message message) throws IOException {
        if (message == null || message.isCompressed()) {
            return;
        }
        ByteSequence content = message.getContent();
        if (content == null) {
            return;
        }
        if (message instanceof ActiveMQTextMessage) {
            validateText(content);
        } else if (message instanceof ActiveMQMapMessage) {
            validatePrimitiveMap(content);
        } else if (message instanceof ActiveMQStreamMessage) {
            validateStream(content);
        }
    }

    /**
     * Validates the message data a selector is evaluated against: the message properties
     * and, for XPATH selectors, the message body.
     *
     * @param context the context holding the message the selector is evaluated against
     * @param selector the selector of the subscription, may be null
     * @throws JMSException a MessageFormatException if the message is corrupt
     */
    public static void validateForSelector(MessageEvaluationContext context, String selector) throws JMSException {
        Message message;
        try {
            message = context.getMessage();
        } catch (IOException e) {
            throw JMSExceptionSupport.create(e);
        }
        try {
            validateProperties(message);
            if (selector != null && isBodySelector(selector)) {
                validateContent(message);
            }
        } catch (IOException e) {
            throw JMSExceptionSupport.createMessageFormatException(e);
        }
    }

    /**
     * Validates data written by MarshallingSupport.marshalPrimitiveMap, which is the format
     * of the message properties and of the body of a map message.
     *
     * @param data the marshalled map
     * @throws UnmarshalEOFException if the data is corrupt
     */
    public static void validatePrimitiveMap(ByteSequence data) throws IOException {
        DataInputStream in = createInput(data);
        try {
            int size = in.readInt();
            // a null map can't be read back as the properties or map body
            if (size < 0) {
                throw new UnmarshalEOFException("Primitive map has an invalid size: " + size);
            }
            validateMapEntries(in, size, false, 0);
        } catch (UnmarshalEOFException e) {
            throw e;
        } catch (EOFException e) {
            throw truncated(e);
        }
    }

    /**
     * Validates data written by MarshallingSupport.writeUTF8, which is the format of the
     * body of a text message.
     *
     * @param data the marshalled text
     * @throws UnmarshalEOFException if the data is corrupt
     */
    public static void validateText(ByteSequence data) throws IOException {
        DataInputStream in = createInput(data);
        try {
            // a negative length is read back as a null text
            int length = in.readInt();
            if (length > 0) {
                validateBufferSize(in, length);
            }
        } catch (UnmarshalEOFException e) {
            throw e;
        } catch (EOFException e) {
            throw truncated(e);
        }
    }

    /**
     * Validates the body of a stream message, a sequence of marshalled primitives.
     *
     * @param data the marshalled stream
     * @throws UnmarshalEOFException if the data is corrupt
     */
    public static void validateStream(ByteSequence data) throws IOException {
        DataInputStream in = createInput(data);
        try {
            while (in.available() > 0) {
                validateStreamPrimitive(in);
            }
        } catch (UnmarshalEOFException e) {
            throw e;
        } catch (EOFException e) {
            throw truncated(e);
        }
    }

    private static void validateMap(DataInputStream in, boolean force, int depth) throws IOException {
        validateDepth(depth);
        int size = in.readInt();
        if (size >= 0) {
            validateMapEntries(in, size, force, depth);
        }
    }

    private static void validateMapEntries(DataInputStream in, int size, boolean force, int depth) throws IOException {
        // Every entry takes at least one byte, so the number of entries
        // can never be larger than the remaining bytes
        validateBufferSize(in, size);
        for (int i = 0; i < size; i++) {
            // the key written with writeUTF
            skip(in, in.readUnsignedShort());
            validatePrimitive(in, force, depth);
        }
    }

    private static void validateList(DataInputStream in, int depth) throws IOException {
        validateDepth(depth);
        int size = validateLength(in, in.readInt());
        for (int i = 0; i < size; i++) {
            validatePrimitive(in, true, depth);
        }
    }

    // follows MarshallingSupport.unmarshalPrimitive, the force flag is set for
    // values nested in maps and lists
    private static void validatePrimitive(DataInputStream in, boolean force, int depth) throws IOException {
        byte type = in.readByte();
        switch (type) {
        case MarshallingSupport.NULL:
            break;
        case MarshallingSupport.BYTE_TYPE:
        case MarshallingSupport.BOOLEAN_TYPE:
            skip(in, 1);
            break;
        case MarshallingSupport.CHAR_TYPE:
        case MarshallingSupport.SHORT_TYPE:
            skip(in, 2);
            break;
        case MarshallingSupport.INTEGER_TYPE:
        case MarshallingSupport.FLOAT_TYPE:
            skip(in, 4);
            break;
        case MarshallingSupport.LONG_TYPE:
        case MarshallingSupport.DOUBLE_TYPE:
            skip(in, 8);
            break;
        case MarshallingSupport.BYTE_ARRAY_TYPE:
            skip(in, validateLength(in, in.readInt()));
            break;
        case MarshallingSupport.STRING_TYPE:
            skip(in, in.readUnsignedShort());
            break;
        case MarshallingSupport.BIG_STRING_TYPE: {
            int length = in.readInt();
            // a forced big string with a negative length is read back as null
            if (!force || length >= 0) {
                skip(in, validateLength(in, length));
            }
            break;
        }
        case MarshallingSupport.MAP_TYPE:
            validateMap(in, true, depth + 1);
            break;
        case MarshallingSupport.LIST_TYPE:
            validateList(in, depth + 1);
            break;
        default:
            throw new UnmarshalEOFException("Unknown primitive type: " + type);
        }
    }

    // follows ActiveMQStreamMessage.readObject
    private static void validateStreamPrimitive(DataInputStream in) throws IOException {
        byte type = in.readByte();
        switch (type) {
        case MarshallingSupport.NULL:
            break;
        case MarshallingSupport.BYTE_TYPE:
        case MarshallingSupport.BOOLEAN_TYPE:
            skip(in, 1);
            break;
        case MarshallingSupport.CHAR_TYPE:
        case MarshallingSupport.SHORT_TYPE:
            skip(in, 2);
            break;
        case MarshallingSupport.INTEGER_TYPE:
        case MarshallingSupport.FLOAT_TYPE:
            skip(in, 4);
            break;
        case MarshallingSupport.LONG_TYPE:
        case MarshallingSupport.DOUBLE_TYPE:
            skip(in, 8);
            break;
        case MarshallingSupport.BYTE_ARRAY_TYPE:
            skip(in, validateLength(in, in.readInt()));
            break;
        case MarshallingSupport.STRING_TYPE:
            skip(in, in.readUnsignedShort());
            break;
        case MarshallingSupport.BIG_STRING_TYPE: {
            // a negative length is read back as null
            int length = in.readInt();
            if (length >= 0) {
                skip(in, length);
            }
            break;
        }
        default:
            throw new UnmarshalEOFException("Unknown stream message type: " + type);
        }
    }

    private static int validateLength(DataInputStream in, int length) throws IOException {
        if (length < 0) {
            throw new UnmarshalEOFException("Invalid negative size: " + length);
        }
        return validateBufferSize(in, length);
    }

    private static int validateBufferSize(DataInputStream in, int size) throws IOException {
        // The size should never be more than what is remaining to read
        if (size > in.available()) {
            throw new UnmarshalEOFException("Read is greater than remaining available data in the stream, size: "
                    + size + ", available: " + in.available());
        }
        return size;
    }

    private static void validateDepth(int depth) throws IOException {
        if (depth > MAX_UNMARSHAL_DEPTH) {
            throw new UnmarshalEOFException("Max unmarshaling depth: " + MAX_UNMARSHAL_DEPTH + " exceeded, depth: " + depth);
        }
    }

    private static void skip(DataInputStream in, int length) throws IOException {
        validateBufferSize(in, length);
        int skipped = 0;
        while (skipped < length) {
            int count = in.skipBytes(length - skipped);
            if (count <= 0) {
                throw new UnmarshalEOFException("Unexpected end of marshalled data");
            }
            skipped += count;
        }
    }

    private static DataInputStream createInput(ByteSequence data) {
        return new DataInputStream(new ByteArrayInputStream(data.getData(), data.getOffset(), data.getLength()));
    }

    private static UnmarshalEOFException truncated(EOFException cause) {
        UnmarshalEOFException exception = new UnmarshalEOFException("Marshalled data is truncated");
        exception.initCause(cause);
        return exception;
    }

    // XPATH selectors evaluate the body of the message
    private static boolean isBodySelector(String selector) {
        for (int i = 0; i <= selector.length() - XPATH.length(); i++) {
            if (selector.regionMatches(true, i, XPATH, 0, XPATH.length())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Thrown when the marshalled state of a message is corrupt and can't be unmarshalled.
     */
    public static class UnmarshalEOFException extends EOFException {

        private static final long serialVersionUID = 5627617254385468224L;

        public UnmarshalEOFException(String message) {
            super(message);
        }
    }
}
