package blog;

import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;

import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.FunctionHint;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.types.Row;

/** Expands a timestamp into the demo's 2- and 4-minute windows with a one-minute hop. */
@FunctionHint(output = @DataTypeHint(
        "ROW<window_minutes INT, window_start TIMESTAMP(3), window_end TIMESTAMP(3)>"))
public class AssignWindows extends TableFunction<Row> {
    private static final int[] WINDOW_LENGTHS_MINUTES = {2, 4};

    public void eval(LocalDateTime observedAt) {
        LocalDateTime minute = observedAt.truncatedTo(ChronoUnit.MINUTES);
        for (int windowMinutes : WINDOW_LENGTHS_MINUTES) {
            for (int endOffsetMinutes = 1; endOffsetMinutes <= windowMinutes; endOffsetMinutes++) {
                LocalDateTime end = minute.plusMinutes(endOffsetMinutes);
                collect(Row.of(windowMinutes, end.minusMinutes(windowMinutes), end));
            }
        }
    }
}
