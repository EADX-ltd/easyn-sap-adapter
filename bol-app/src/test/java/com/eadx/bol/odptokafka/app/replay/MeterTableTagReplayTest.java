package com.eadx.bol.odptokafka.app.replay;

import com.eadx.bol.odptokafka.adapter.kafka.producer.base.KafkaProducer;
import com.eadx.bol.odptokafka.adapter.service.base.OdpService;
import com.eadx.bol.odptokafka.adapter.GlobalMeterRegistry;
import com.eadx.bol.odptokafka.adapter.sample.SampleTable;
import io.micrometer.core.instrument.Measurement;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Statistic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.ArgumentMatchers;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

/**
 * On the Replay, the send-failure meter of the real sample table's producer and the load meters of a load of the same
 * table tag one {@code table} value, the table name of the sample's definition. SAP is replaced by the sample
 * recording, Kafka by a mocked template whose every send fails; {@link GlobalMeterRegistry} joins a fresh
 * registry to Micrometer's global registry for the test. Only meters that counted an event in the test are read, because meters
 * other tests left in the global registry join the fresh registry at count 0.
 */
@ExtendWith(NativeJcoLibrary.class)
class MeterTableTagReplayTest {

    private static final String TABLE = SampleRecording.TABLE;
    /** The tag value: the table name the sample's definition gives. */
    private static final String TABLE_TAG = SampleTable.C_SALESORGANIZATIONDEX.getTableName();

    @RegisterExtension
    final GlobalMeterRegistry meters = new GlobalMeterRegistry();

    @Test
    @DisplayName("a failed send of the sample table's producer and a load of the table tag the same table name")
    void failedSendAndLoadTagTheSameTableName() throws Exception {
        @SuppressWarnings("unchecked")
        KafkaTemplate<Object, Object> failing = mock(KafkaTemplate.class);
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("stated send failure")))
                .when(failing).send(ArgumentMatchers.<ProducerRecord<Object, Object>>any());
        AtomicReference<Object> captured = new AtomicReference<>();
        List<OdpCallRecords.Call> calls = SampleRecording.calls();
        OdpReplayRig rig = OdpReplayRig.of(TABLE, new ReplayOdpDataProvider(calls).provider(),
                OdpReplayRig.recordedPackageSize(calls), failing, producer -> {
                    captured.set(producer);
                    return producer;
                });

        rig.service().resetDelta();
        assertThrows(Exception.class, () -> rig.service().loadBatches(OdpService.ExtractionMode.D),
                "table " + TABLE + ": the recorded delta load failed");
        @SuppressWarnings("unchecked")
        KafkaProducer<Object, Object, Object> producer = (KafkaProducer<Object, Object, Object>) captured.get();
        CompletableFuture<SendResult<Object, Object>> future = producer.sendAvro(null, null);
        assertThrows(CompletionException.class, future::join, "the send through the failing template");

        assertEquals(Set.of(TABLE_TAG), tableTags("bol.load.duration"), "table " + TABLE + " bol.load.duration: table tag values");
        assertEquals(Set.of(TABLE_TAG), tableTags("bol.send.failures"), "table " + TABLE + " bol.send.failures: table tag values");
    }

    private Set<String> tableTags(String meter) {
        return meters.registry().find(meter).meters().stream()
                .filter(MeterTableTagReplayTest::recorded)
                .map(m -> m.getId().getTag("table"))
                .collect(Collectors.toSet());
    }

    // meters left in the global registry by earlier tests join the fresh registry at count 0
    private static boolean recorded(Meter meter) {
        for (Measurement measurement : meter.measure()) {
            if (measurement.getStatistic() == Statistic.COUNT && measurement.getValue() > 0) {
                return true;
            }
        }
        return false;
    }
}
