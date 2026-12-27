package io.mlfeatureengine.expression;

import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;
import java.time.Duration;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Strict parser shared by batch and stream planners; deliberately avoids backend-specific SQL. */
@Component
public class FeatureExpressionParser {
    private static final Pattern WINDOW = Pattern.compile("(?i)^(sum|count|count_distinct|avg|min|max)\\(([a-zA-Z_][a-zA-Z0-9_]*)\\)\\s+over\\s+(\\d+)([smhdw])$");
    private static final Pattern LAST = Pattern.compile("(?i)^last_value\\(([a-zA-Z_][a-zA-Z0-9_]*)\\)\\s+by\\s+([a-zA-Z_][a-zA-Z0-9_]*)$");
    public FeatureExpression parse(String expression) {
        if (expression == null) throw invalid("Expression is required");
        Matcher window = WINDOW.matcher(expression.trim());
        if (window.matches()) return new FeatureExpression(FeatureExpression.Operation.valueOf(window.group(1).toUpperCase(Locale.ROOT)), window.group(2), duration(window.group(3), window.group(4)), null);
        Matcher last = LAST.matcher(expression.trim());
        if (last.matches()) return new FeatureExpression(FeatureExpression.Operation.LAST_VALUE, last.group(1), null, last.group(2));
        throw invalid("Unsupported feature expression. Use aggregate(field) over <number><s|m|h|d|w> or last_value(field) by timestamp");
    }
    public void validateResultType(FeatureExpression expression, String valueType) {
        boolean numeric = switch (expression.operation()) { case SUM, AVG -> true; default -> false; };
        if (numeric && !("double".equalsIgnoreCase(valueType) || "float".equalsIgnoreCase(valueType) || "decimal".equalsIgnoreCase(valueType) || "long".equalsIgnoreCase(valueType) || "int".equalsIgnoreCase(valueType)))
            throw invalid(expression.operation() + " requires a numeric feature valueType");
    }
    private Duration duration(String amount, String unit) { return switch (unit) { case "s" -> Duration.ofSeconds(Long.parseLong(amount)); case "m" -> Duration.ofMinutes(Long.parseLong(amount)); case "h" -> Duration.ofHours(Long.parseLong(amount)); case "d" -> Duration.ofDays(Long.parseLong(amount)); case "w" -> Duration.ofDays(Long.parseLong(amount) * 7); default -> throw invalid("Invalid window unit"); }; }
    private ResponseStatusException invalid(String message) { return new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY, message); }
}
