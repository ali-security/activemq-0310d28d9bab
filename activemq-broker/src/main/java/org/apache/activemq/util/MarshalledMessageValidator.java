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

import javax.jms.MessageFormatException;

import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQStreamMessage;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.command.Message;

/**
 * Validates the marshalled properties and body of a {@link Message} received by the broker
 * before anything unmarshals them.
 * <p>
 * The primitive map, list, string and byte array encodings written by {@link MarshallingSupport}
 * carry their own entry counts and byte lengths, and unmarshalling them allocates collections and
 * buffers sized from those values. A crafted message can declare counts and lengths far larger
 * than the data it actually carries, which makes whoever unmarshals it (selector evaluation,
 * protocol conversion, browsing, a consumer) allocate excessive amounts of memory, or it can nest
 * maps and lists deep enough to exhaust the stack.
 * <p>
 * This walks the encoded data without allocating anything sized from the declared values and
 * rejects the message when a declared count or length is larger than the data remaining in the
 * buffer, when maps and lists are nested more than {@link #MAX_DEPTH} levels deep, or when the
 * encoding is otherwise unreadable.
 *
 * @see <a href="https://www.cve.org/CVERecord?id=CVE-2026-53917">CVE-2026-53917</a>
 */
public final class MarshalledMessageValidator {

    /**
     * Maximum nesting depth of maps and lists, the top level map or stream being depth 0.
     */
    public static final int MAX_DEPTH = Byte.MAX_VALUE;

    // The smallest possible encoded map entry is an empty key (unsigned short length)
    // followed by a NULL type byte and the smallest list element is a NULL type byte.
    // A declared number of entries can never be larger than the remaining bytes allow.
    private static final int MIN_MAP_ENTRY_SIZE = 3;
    private static final int MIN_LIST_ELEMENT_SIZE = 1;

    private MarshalledMessageValidator() {
    }

    /**
     * Validates the marshalled properties and, for map, text and stream messages, the
     * marshalled body of the given message.
     *
     * @param message the message to validate
     * @throws MessageFormatException if the marshalled data is malformed or declares sizes
     *         larger than the data it contains
     */
    public static void validate(Message message) throws MessageFormatException {
        if (message == null) {
            return;
        }

        try {
            DataInputStream properties = createInput(message.getMarshalledProperties());
            if (properties != null) {
                validatePrimitiveMap(properties, 0);
            }

            // A compressed body is only inflated lazily by whoever reads it, the
            // declared sizes of a compressed body can't be checked against the
            // compressed data so leave those to the reader
            DataInputStream content = message.isCompressed() ? null : createInput(message.getContent());
            if (content != null) {
                if (message instanceof ActiveMQMapMessage) {
                    validatePrimitiveMap(content, 0);
                } else if (message instanceof ActiveMQTextMessage) {
                    validateText(content);
                } else if (message instanceof ActiveMQStreamMessage) {
                    validateStream(content);
                }
            }
        } catch (IOException e) {
            throw JMSExceptionSupport.createMessageFormatException(e);
        }
    }

    private static DataInputStream createInput(ByteSequence sequence) {
        // an empty buffer does not declare any sizes so there is nothing to validate
        if (sequence == null || sequence.getData() == null || sequence.getLength() <= 0) {
            return null;
        }
        // available() of a ByteArrayInputStream is the exact number of remaining bytes
        return new DataInputStream(new ByteArrayInputStream(sequence.getData(), sequence.getOffset(), sequence.getLength()));
    }

    // Body of an ActiveMQTextMessage, an int length (-1 for null) followed by the UTF-8 bytes
    private static void validateText(DataInputStream in) throws IOException {
        validateRemaining(in, in.readInt());
    }

    // Body of an ActiveMQStreamMessage, a sequence of type tagged primitives up to the end of the data
    private static void validateStream(DataInputStream in) throws IOException {
        while (in.available() > 0) {
            validatePrimitive(in, 1);
        }
    }

    private static void validatePrimitiveMap(DataInputStream in, int depth) throws IOException {
        validateDepth(depth);

        int size = in.readInt();
        if (size < 0) {
            // a negative size is a null map
            return;
        }
        validateCount(in, size, MIN_MAP_ENTRY_SIZE);

        for (int i = 0; i < size; i++) {
            skip(in, validateRemaining(in, in.readUnsignedShort()));
            validatePrimitive(in, depth + 1);
        }
    }

    private static void validatePrimitiveList(DataInputStream in, int depth) throws IOException {
        validateDepth(depth);

        int size = in.readInt();
        validateCount(in, size, MIN_LIST_ELEMENT_SIZE);

        for (int i = 0; i < size; i++) {
            validatePrimitive(in, depth + 1);
        }
    }

    private static void validatePrimitive(DataInputStream in, int depth) throws IOException {
        byte type = in.readByte();
        switch (type) {
        case MarshallingSupport.NULL:
            break;
        case MarshallingSupport.BOOLEAN_TYPE:
        case MarshallingSupport.BYTE_TYPE:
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
        case MarshallingSupport.STRING_TYPE:
            skip(in, validateRemaining(in, in.readUnsignedShort()));
            break;
        case MarshallingSupport.BYTE_ARRAY_TYPE:
        case MarshallingSupport.BIG_STRING_TYPE:
            skip(in, validateRemaining(in, in.readInt()));
            break;
        case MarshallingSupport.MAP_TYPE:
            validatePrimitiveMap(in, depth);
            break;
        case MarshallingSupport.LIST_TYPE:
            validatePrimitiveList(in, depth);
            break;
        default:
            throw new IOException("Unknown primitive type: " + type);
        }
    }

    private static void validateCount(DataInputStream in, int count, int minElementSize) throws IOException {
        if ((long) count * minElementSize > in.available()) {
            throw new IOException("Read is greater than remaining available data in the stream");
        }
    }

    private static int validateRemaining(DataInputStream in, int size) throws IOException {
        // The size should never be more than what is remaining to read
        if (size > in.available()) {
            throw new IOException("Read is greater than remaining available data in the stream");
        }
        return size;
    }

    private static void validateDepth(int depth) throws IOException {
        if (depth > MAX_DEPTH) {
            throw new IOException("Max unmarshaling depth: " + MAX_DEPTH + " exceeded, depth: " + depth);
        }
    }

    private static void skip(DataInputStream in, int length) throws IOException {
        if (length > 0 && in.skipBytes(length) != length) {
            throw new EOFException("Unexpected end of marshalled data");
        }
    }
}
