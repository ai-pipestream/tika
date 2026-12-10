/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.tika.grpc.v2;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumDescriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.Descriptors.ServiceDescriptor;

/**
 * The v2 protos' wire contract as sorted lines of text, one per field, enum value, reserved
 * number or name, and RPC, so a change shows up as a readable diff, and a check of which
 * changes break existing clients. Only what reaches the wire or the generated code counts:
 * comments and option order do not.
 */
final class WireContract {

    /** Each line of the contract under the element it belongs to, e.g. a message's name. */
    final Map<String, TreeSet<String>> elements;

    private WireContract(Map<String, TreeSet<String>> elements) {
        this.elements = elements;
    }

    static WireContract of(FileDescriptor... files) {
        Map<String, TreeSet<String>> elements = new TreeMap<>();
        List<FileDescriptor> sorted = new ArrayList<>(List.of(files));
        sorted.sort(Comparator.comparing(FileDescriptor::getName));
        for (FileDescriptor file : sorted) {
            for (Descriptor message : file.getMessageTypes()) {
                addMessage(message, elements);
            }
            for (EnumDescriptor e : file.getEnumTypes()) {
                addEnum(e, elements);
            }
            for (ServiceDescriptor service : file.getServices()) {
                TreeSet<String> lines = elements.computeIfAbsent(
                        "service " + service.getFullName(), k -> new TreeSet<>());
                for (MethodDescriptor method : service.getMethods()) {
                    lines.add("rpc " + method.getName() + " "
                            + (method.isClientStreaming() ? "stream " : "")
                            + method.getInputType().getFullName() + " -> "
                            + (method.isServerStreaming() ? "stream " : "")
                            + method.getOutputType().getFullName());
                }
            }
        }
        return new WireContract(elements);
    }

    private static void addMessage(Descriptor message, Map<String, TreeSet<String>> elements) {
        TreeSet<String> lines = new TreeSet<>(FIELD_ORDER);
        elements.put("message " + message.getFullName(), lines);
        for (FieldDescriptor field : message.getFields()) {
            String oneof = field.getRealContainingOneof() == null ? ""
                    : " oneof=" + field.getRealContainingOneof().getName();
            lines.add("field " + field.getNumber() + " " + field.getName() + " "
                    + label(field) + type(field) + oneof);
        }
        DescriptorProto proto = message.toProto();
        for (DescriptorProto.ReservedRange range : proto.getReservedRangeList()) {
            for (int n = range.getStart(); n < range.getEnd(); n++) {
                lines.add("reserved " + n);
            }
        }
        for (String name : proto.getReservedNameList()) {
            lines.add("reserved-name " + name);
        }
        for (Descriptor nested : message.getNestedTypes()) {
            addMessage(nested, elements);
        }
        for (EnumDescriptor e : message.getEnumTypes()) {
            addEnum(e, elements);
        }
    }

    private static void addEnum(EnumDescriptor e, Map<String, TreeSet<String>> elements) {
        TreeSet<String> lines = new TreeSet<>(FIELD_ORDER);
        elements.put("enum " + e.getFullName(), lines);
        for (EnumValueDescriptor value : e.getValues()) {
            lines.add("value " + value.getNumber() + " " + value.getName());
        }
        EnumDescriptorProto proto = e.toProto();
        for (EnumDescriptorProto.EnumReservedRange range : proto.getReservedRangeList()) {
            for (int n = range.getStart(); n <= range.getEnd(); n++) {
                lines.add("reserved " + n);
            }
        }
        for (String name : proto.getReservedNameList()) {
            lines.add("reserved-name " + name);
        }
    }

    private static String label(FieldDescriptor field) {
        if (field.isRepeated()) {
            return field.isMapField() ? "map " : "repeated ";
        }
        return field.hasPresence() && field.getRealContainingOneof() == null
                && field.getJavaType() != FieldDescriptor.JavaType.MESSAGE ? "optional " : "";
    }

    private static String type(FieldDescriptor field) {
        return switch (field.getType()) {
            case MESSAGE, GROUP -> field.getMessageType().getFullName();
            case ENUM -> field.getEnumType().getFullName();
            default -> field.getType().name().toLowerCase(java.util.Locale.ROOT);
        };
    }

    /** Numbered lines in number order, then the rest by name. */
    private static final Comparator<String> FIELD_ORDER = Comparator
            .comparingInt(WireContract::numberOf)
            .thenComparing(Comparator.naturalOrder());

    private static int numberOf(String line) {
        String[] parts = line.split(" ");
        if (parts.length > 1 && (parts[0].equals("field") || parts[0].equals("value")
                || parts[0].equals("reserved"))) {
            try {
                return Integer.parseInt(parts[1]);
            } catch (NumberFormatException e) {
                return Integer.MAX_VALUE;
            }
        }
        return Integer.MAX_VALUE;
    }

    String render() {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, TreeSet<String>> element : elements.entrySet()) {
            sb.append(element.getKey()).append('\n');
            for (String line : element.getValue()) {
                sb.append("  ").append(line).append('\n');
            }
        }
        return sb.toString();
    }

    static WireContract parse(String text) {
        Map<String, TreeSet<String>> elements = new TreeMap<>();
        TreeSet<String> current = null;
        for (String line : text.split("\n")) {
            if (line.isBlank() || line.startsWith("#")) {
                continue;
            }
            if (line.startsWith("  ")) {
                current.add(line.trim());
            } else {
                current = new TreeSet<>(FIELD_ORDER);
                elements.put(line.trim(), current);
            }
        }
        return new WireContract(elements);
    }

    /**
     * The changes from {@code baseline} to this contract that break a client built against
     * the baseline: a message, enum or RPC that is gone, or a field or enum number whose name
     * or type changed or that is gone without being reserved. Adding is never breaking.
     */
    List<String> breakingChangesFrom(WireContract baseline) {
        List<String> breaking = new ArrayList<>();
        for (Map.Entry<String, TreeSet<String>> element : baseline.elements.entrySet()) {
            String name = element.getKey();
            TreeSet<String> now = elements.get(name);
            if (now == null) {
                breaking.add(name + " was removed");
                continue;
            }
            Map<String, String> numbered = numbered(now);
            for (String line : element.getValue()) {
                String[] parts = line.split(" ");
                switch (parts[0]) {
                    case "field", "value" -> {
                        String current = numbered.get(parts[1]);
                        if (current == null) {
                            breaking.add(name + ": " + line + " was removed without reserving "
                                    + parts[1] + " and " + parts[2]);
                        } else if (current.startsWith("reserved ")) {
                            if (!now.contains("reserved-name " + parts[2])) {
                                breaking.add(name + ": " + line + " was reserved by number but "
                                        + "its name " + parts[2] + " was not");
                            }
                        } else if (!current.equals(line)) {
                            breaking.add(name + ": " + line + " became " + current);
                        }
                    }
                    case "reserved", "reserved-name" -> {
                        if (!now.contains(line)) {
                            breaking.add(name + ": " + line + " is no longer reserved");
                        }
                    }
                    case "rpc" -> {
                        if (!now.contains(line)) {
                            breaking.add(name + ": " + line + " changed or was removed");
                        }
                    }
                    default -> breaking.add(name + ": unknown baseline line " + line);
                }
            }
        }
        return breaking;
    }

    private static Map<String, String> numbered(TreeSet<String> lines) {
        Map<String, String> byNumber = new LinkedHashMap<>();
        for (String line : lines) {
            String[] parts = line.split(" ");
            if (parts[0].equals("field") || parts[0].equals("value")
                    || parts[0].equals("reserved")) {
                byNumber.put(parts[1], line);
            }
        }
        return byNumber;
    }
}
