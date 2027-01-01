package com.sqlrec.connectors.opensearch;

import com.sqlrec.common.schema.BoundFilter;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Compiles a scalar predicate that cannot be expressed with indexed terms or ranges. */
final class OpenSearchFilterScript {
    private final OpenSearchQueryBuilder query;
    private final Map<String, Object> params = new LinkedHashMap<>();
    private final StringBuilder source = new StringBuilder();
    private int locals;

    OpenSearchFilterScript(OpenSearchQueryBuilder query) {
        this.query = query;
    }

    Map<String, Object> predicate(RexNode node, boolean negated) {
        String result = expression(node);
        // UNKNOWN must fail in both polarities.
        return filter((negated ? "Boolean.FALSE" : "Boolean.TRUE") + ".equals(" + result + ")");
    }

    Map<String, Object> present(RexNode field) {
        return filter(expression(field) + " != null");
    }

    private Map<String, Object> filter(String condition) {
        // ScoreScript exposes _source (including empty arrays and unanalyzed strings).
        // This binary score is used only inside bool.filter and never ranks documents.
        source.append("return (").append(condition).append(") ? 1.0 : 0.0;");
        return Map.of("script_score", Map.of("query", Map.of("match_all", Map.of()), "min_score", 1,
                "script", Map.of("lang", "painless", "source", source.toString(), "params", params)));
    }

    // Only generated names and allowlisted operations enter the script, including during validation.
    private String param(Object value) {
        String name = "p" + params.size();
        params.put(name, value);
        return "params." + name;
    }

    private String local(String expr) {
        String name = "v" + locals++;
        source.append("def ").append(name).append(" = ").append(expr).append(";\n");
        return name;
    }

    private String expression(RexNode node) {
        if (node instanceof RexInputRef) {
            String field = local("params['_source'][" + param(query.field(node)) + "]");
            // JSON can deserialize small BIGINTs as Integer. Widen before doing arithmetic.
            return node.getType().getSqlTypeName() == SqlTypeName.BIGINT
                    ? local(field + " == null ? null : " + field + ".longValue()") : field;
        }
        if (BoundFilter.isValue(node)) return param(query.value(node));
        if (!(node instanceof RexCall)) throw OpenSearchQueryBuilder.unsupported(node);
        RexCall call = (RexCall) node;
        List<RexNode> args = call.getOperands();
        if (args.isEmpty()) throw OpenSearchQueryBuilder.unsupported(call);
        switch (call.getKind()) {
            case CASE:
                return conditional(args);
            case AND:
            case OR:
                return logical(args, call.isA(SqlKind.AND));
            case COALESCE:
                String result = local("null");
                for (RexNode arg : args) {
                    source.append("if (").append(result).append(" == null) {\n");
                    String value = expression(arg);
                    source.append(result).append(" = ").append(value).append(";\n}\n");
                }
                return result;
            case TRIM:
                if (args.size() != 3 || !(args.get(0) instanceof RexLiteral)
                        || !"BOTH".equals(String.valueOf(((RexLiteral) args.get(0)).getValue()))
                        || !(args.get(1) instanceof RexLiteral)
                        || !" ".equals(((RexLiteral) args.get(1)).getValueAs(String.class))) {
                    throw OpenSearchQueryBuilder.unsupported(call);
                }
                return method(expression(args.get(2)), ".trim()");
            default:
                break;
        }
        if (args.size() == 1) return unary(call, expression(args.get(0)));
        if (args.size() == 2) return binary(call, expression(args.get(0)), expression(args.get(1)));
        throw OpenSearchQueryBuilder.unsupported(call);
    }

    private String unary(RexCall call, String a) {
        switch (call.getKind()) {
            case IS_NULL: return local(a + " == null");
            case IS_NOT_NULL: return local(a + " != null");
            case IS_TRUE: return local("Boolean.TRUE.equals(" + a + ")");
            case IS_FALSE: return local("Boolean.FALSE.equals(" + a + ")");
            case IS_NOT_TRUE: return local("!Boolean.TRUE.equals(" + a + ")");
            case IS_NOT_FALSE: return local("!Boolean.FALSE.equals(" + a + ")");
            case NOT: return local(a + " == null ? null : !" + a);
            case MINUS_PREFIX: return local(a + " == null ? null : -" + a);
            case CAST: return cast(call, a);
            default: break;
        }
        switch (call.getOperator().getName().toUpperCase(Locale.ROOT)) {
            case "LOWER": return method(a, ".toLowerCase(Locale.ROOT)");
            case "UPPER": return method(a, ".toUpperCase(Locale.ROOT)");
            case "CHAR_LENGTH":
            case "CHARACTER_LENGTH": return method(a, ".length()");
            case "CARDINALITY":
                if (call.getOperands().get(0).getType().getSqlTypeName() == SqlTypeName.ARRAY) return method(a, ".size()");
                break;
            default: break;
        }
        throw OpenSearchQueryBuilder.unsupported(call);
    }

    private String binary(RexCall call, String a, String b) {
        String op;
        switch (call.getKind()) {
            case PLUS: op = "+"; break;
            case MINUS: op = "-"; break;
            case TIMES: op = "*"; break;
            case DIVIDE: op = "/"; break;
            case MOD: op = "%"; break;
            case EQUALS: op = "=="; break;
            case NOT_EQUALS: op = "!="; break;
            case GREATER_THAN:
            case GREATER_THAN_OR_EQUAL:
            case LESS_THAN:
            case LESS_THAN_OR_EQUAL:
                op = call.getKind().sql;
                if (SqlTypeName.CHAR_TYPES.contains(call.getOperands().get(0).getType().getSqlTypeName())) {
                    return nullSafe(a, b, a + ".compareTo(" + b + ") " + op + " 0");
                }
                break;
            default: throw OpenSearchQueryBuilder.unsupported(call);
        }
        return nullSafe(a, b, a + " " + op + " " + b);
    }

    private String method(String value, String method) {
        return local(value + " == null ? null : " + value + method);
    }

    private String nullSafe(String a, String b, String expr) {
        return local(a + " == null || " + b + " == null ? null : (" + expr + ")");
    }

    // Inside CASE, FALSE dominates AND, TRUE dominates OR, and otherwise NULL propagates.
    private String logical(List<RexNode> args, boolean and) {
        String result = local(Boolean.toString(and));
        String decisive = and ? "Boolean.FALSE" : "Boolean.TRUE";
        for (RexNode arg : args) {
            source.append("if (!").append(decisive).append(".equals(").append(result).append(")) {\n");
            String value = expression(arg);
            source.append("if (").append(value).append(" == null || ").append(decisive)
                    .append(".equals(").append(value).append(")) { ").append(result).append(" = ")
                    .append(value).append("; }\n}\n");
        }
        return result;
    }

    // Emit branch-local statements so an unused branch cannot trigger a cast or division error.
    private String conditional(List<RexNode> args) {
        String result = local("null");
        for (int i = 0; i < args.size() - 1; i += 2) {
            String test = expression(args.get(i));
            source.append("if (Boolean.TRUE.equals(").append(test).append(")) {\n");
            String value = expression(args.get(i + 1));
            source.append(result).append(" = ").append(value).append(";\n} else {\n");
        }
        String fallback = expression(args.get(args.size() - 1));
        source.append(result).append(" = ").append(fallback).append(";\n").append("}\n".repeat(args.size() / 2));
        return result;
    }

    private String cast(RexCall call, String a) {
        SqlTypeName input = call.getOperands().get(0).getType().getSqlTypeName();
        boolean string = SqlTypeName.CHAR_TYPES.contains(input);
        if (!string && !SqlTypeName.NUMERIC_TYPES.contains(input)) throw OpenSearchQueryBuilder.unsupported(call);
        String conversion;
        switch (call.getType().getSqlTypeName()) {
            case BIGINT: conversion = string ? "Long.parseLong(" + a + ".trim())" : a + ".longValue()"; break;
            case INTEGER: conversion = string ? "Integer.parseInt(" + a + ".trim())" : a + ".intValue()"; break;
            case DOUBLE: conversion = string ? "Double.parseDouble(" + a + ".trim())" : a + ".doubleValue()"; break;
            case VARCHAR:
                conversion = a + ".toString()";
                int length = call.getType().getPrecision();
                if (length >= 0) conversion += ".substring(0, Math.min(" + length + ", " + a + ".toString().length()))";
                break;
            default: throw OpenSearchQueryBuilder.unsupported(call);
        }
        return local(a + " == null ? null : " + conversion);
    }
}
