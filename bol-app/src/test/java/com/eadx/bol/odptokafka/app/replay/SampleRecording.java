package com.eadx.bol.odptokafka.app.replay;

import java.io.IOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

/**
 * The hand-written ODP recording of the sample table on the test classpath: RESET, OPEN, FETCH and CLOSE of one delta
 * load, in the format {@link OdpCallRecords} reads. Replay tests hand its path to the rig and the load factories.
 */
public final class SampleRecording {

    /** The sample table the recording holds. */
    public static final String TABLE = "C_SALESORGANIZATIONDEX";

    private static final String ROOT = "/replay/sample";

    private SampleRecording() {
    }

    /** The directory that holds one sub-directory of recorded calls per table, as an ODP Fixture root does. */
    public static Path root() {
        URL url = Objects.requireNonNull(SampleRecording.class.getResource(ROOT),
                "no sample recording root " + ROOT + " on the test classpath");
        try {
            return Path.of(url.toURI());
        } catch (URISyntaxException e) {
            throw new IllegalStateException("sample recording root " + ROOT, e);
        }
    }

    /** The directory of the sample table's recorded calls. */
    public static Path dir() {
        return root().resolve(TABLE);
    }

    /** The sample table's recorded calls, in call order. */
    public static List<OdpCallRecords.Call> calls() throws IOException {
        return OdpCallRecords.calls(dir());
    }
}
