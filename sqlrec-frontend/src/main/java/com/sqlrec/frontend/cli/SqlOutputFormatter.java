package com.sqlrec.frontend.cli;

import com.sqlrec.common.internal.utils.JsonRows;
import com.sqlrec.common.internal.utils.TableTextFormatter;
import com.sqlrec.frontend.utils.ResultValueFormatter;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataTypeField;

import java.util.ArrayList;
import java.util.List;
import java.util.StringJoiner;

/**
 * Renders SQL query result rows into printable text lines for the CLI.
 * <p>
 * Supported formats (matched case-insensitively, default {@code table}):
 * <ul>
 *     <li>{@code table} — ASCII box table via {@link TableTextFormatter#formatAsTable}</li>
 *     <li>{@code csv}  — comma-separated, RFC-4180 style quoting</li>
 *     <li>{@code tsv}  — tab-separated, same quoting rules</li>
 *     <li>{@code json} — one JSON object per row wrapped in a JSON array</li>
 * </ul>
 * The class produces {@code List<String>} lines rather than writing to a stream,
 * which keeps it easy to unit-test.
 */
public final class SqlOutputFormatter {

    public static final String TABLE = "table";
    public static final String CSV = "csv";
    public static final String TSV = "tsv";
    public static final String JSON = "json";

    private SqlOutputFormatter() {
    }

    /**
     * Format the given rows for the requested output format.
     *
     * @param rows         result rows; may be empty
     * @param fields       column descriptors (provides column names)
     * @param outputFormat one of {@code table}/{@code csv}/{@code tsv}/{@code json};
     *                     unknown values fall back to {@code table}
     * @return the lines to print; never {@code null}
     */
    public static List<String> format(List<Object[]> rows, List<RelDataTypeField> fields, String outputFormat) {
        String fmt = outputFormat == null ? TABLE : outputFormat.toLowerCase();
        Enumerable<Object[]> displayRows = Linq4j.asEnumerable(rows).select(row -> formatRow(row, fields));
        switch (fmt) {
            case CSV:
                return delimited(displayRows, fields, ",");
            case TSV:
                return delimited(displayRows, fields, "\t");
            case JSON:
                return json(displayRows, fields);
            case TABLE:
            default:
                return TableTextFormatter.formatAsTable(displayRows, fields);
        }
    }

    private static Object[] formatRow(Object[] row, List<RelDataTypeField> fields) {
        if (row == null) {
            return null;
        }
        Object[] values = row.clone();
        for (int i = 0; i < Math.min(values.length, fields.size()); i++) {
            values[i] = ResultValueFormatter.forCli(values[i], fields.get(i).getType());
        }
        return values;
    }

    private static List<String> delimited(Iterable<Object[]> rows, List<RelDataTypeField> fields, String sep) {
        List<String> lines = new ArrayList<>();
        StringJoiner header = new StringJoiner(sep);
        for (RelDataTypeField field : fields) {
            header.add(quoteField(field.getName(), sep));
        }
        lines.add(header.toString());

        for (Object[] row : rows) {
            StringJoiner values = new StringJoiner(sep);
            for (int i = 0; i < fields.size(); i++) {
                Object value = (row != null && i < row.length) ? row[i] : null;
                values.add(quoteField(value == null ? "NULL" : String.valueOf(value), sep));
            }
            lines.add(values.toString());
        }
        return lines;
    }

    private static List<String> json(Iterable<Object[]> rows, List<RelDataTypeField> fields) {
        List<String> lines = new ArrayList<>();
        lines.add("[");
        var iterator = rows.iterator();
        while (iterator.hasNext()) {
            String rowJson = JsonRows.encodeRowByFields(iterator.next(), fields);
            lines.add("  " + rowJson + (iterator.hasNext() ? "," : ""));
        }
        lines.add("]");
        return lines;
    }

    /**
     * Quote a field value for a delimited format, following RFC-4180 style:
     * if the value contains the separator, a double-quote, or a newline, wrap
     * it in double quotes and escape embedded double-quotes by doubling them.
     */
    public static String quoteField(String value, String sep) {
        if (value.contains(sep) || value.contains("\"") || value.contains("\n") || value.contains("\r")) {
            return "\"" + value.replace("\"", "\"\"") + "\"";
        }
        return value;
    }
}
