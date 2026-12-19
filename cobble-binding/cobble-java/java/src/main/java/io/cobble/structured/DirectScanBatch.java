package io.cobble.structured;

import io.cobble.DirectIoUtils;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

/**
 * A batch of rows returned from {@link DirectScanCursor} in one native call.
 *
 * <p>The rows are borrowed views over the cursor's reusable direct buffer. They remain valid only
 * until the cursor advances again or closes.
 */
public final class DirectScanBatch implements Iterable<DirectScanRow> {
    private static final DirectScanBatch EMPTY =
            new DirectScanBatch(Collections.<DirectScanRow>emptyList());

    private final List<DirectScanRow> rows;

    private DirectScanBatch(List<DirectScanRow> rows) {
        this.rows = rows;
    }

    static DirectScanBatch empty() {
        return EMPTY;
    }

    static DirectScanBatch decode(ByteBuffer encoded, int encodedLength) {
        return new DirectScanBatch(
                DirectIoUtils.decodeScanBatch(
                        encoded, encodedLength, row -> DirectScanRow.decode(row, row.remaining())));
    }

    /** Returns the number of rows in this batch. */
    public int size() {
        return rows.size();
    }

    /** Returns whether this batch contains no rows. */
    public boolean isEmpty() {
        return rows.isEmpty();
    }

    /** Returns one borrowed row view. */
    public DirectScanRow get(int index) {
        return rows.get(index);
    }

    @Override
    public Iterator<DirectScanRow> iterator() {
        return rows.iterator();
    }
}
