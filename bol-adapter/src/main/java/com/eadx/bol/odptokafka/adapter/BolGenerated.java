package com.eadx.bol.odptokafka.adapter;

import com.eadx.bol.odptokafka.adapter.odp.OdpCoordinator;
import com.eadx.bol.odptokafka.adapter.odp.impl.JcoClientProperties;
import com.eadx.bol.odptokafka.adapter.odp.impl.JcoLogonConfiguration;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpConnectorImpl;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpDataProviderImpl;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpViewXsdImpl;
import com.eadx.bol.odptokafka.adapter.odp.impl.OdpProperties;
import com.eadx.bol.odptokafka.adapter.odp.impl.SapSettingsGuard;
import com.eadx.bol.odptokafka.adapter.retry.SapBackoffPolicyImpl;
import com.eadx.bol.odptokafka.adapter.retry.SapRecoveryCallback;
import com.eadx.bol.odptokafka.adapter.retry.SapRetryPolicyImpl;
import com.eadx.bol.odptokafka.adapter.sample.SampleTableConfiguration;
import com.eadx.bol.odptokafka.adapter.service.base.CsvBatchProperties;
import com.eadx.bol.odptokafka.adapter.service.base.ProducerBatchProperties;
import com.eadx.bol.odptokafka.adapter.service.base.SapProperties;
import com.eadx.bol.odptokafka.adapter.table.TableCatalog;
import com.eadx.bol.odptokafka.adapter.tasks.base.DeltaSchedulerTasks;
import com.eadx.bol.odptokafka.adapter.tasks.slot.S4SlotTaskFactory;
import com.eadx.bol.odptokafka.adapter.tasks.slot.SlotScheduledTask;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Import;

/**
 * Auto-configuration of bol-adapter, the only entry of the {@code AutoConfiguration.imports} file of bol-adapter.
 * It scans nothing, as Spring Boot asks of an auto-configuration, and imports by name:
 * <ul>
 *   <li>the components of bol-adapter (SAP ODP connector, table catalog, slot scheduling).</li>
 * </ul>
 * It enables the settings records that the per-table services read through their abstract base.
 * It runs before {@link KafkaAutoConfiguration}: a table's configuration may register a Kafka bean that Spring
 * Boot's Kafka auto-configuration registers only when it is missing, so it must be processed first for Spring Boot
 * to back off.
 */
@Import({
        OdpCoordinator.class,
        JcoLogonConfiguration.class,
        OdpConnectorImpl.class,
        OdpDataProviderImpl.class,
        OdpViewXsdImpl.class,
        SapSettingsGuard.class,
        SapRecoveryCallback.class,
        SapRetryPolicyImpl.class,
        SapBackoffPolicyImpl.class,
        TableCatalog.class,
        SampleTableConfiguration.class,
        S4SlotTaskFactory.class,
        DeltaSchedulerTasks.class,
        SlotScheduledTask.class})
@AutoConfiguration(before = KafkaAutoConfiguration.class)
@EnableConfigurationProperties({JcoClientProperties.class, OdpProperties.class, CsvBatchProperties.class,
        ProducerBatchProperties.class, SapProperties.class})
public class BolGenerated {

}
