package com.eadx.bol.odptokafka.adapter.markers;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AccessLevel;
import lombok.Data;
import lombok.experimental.FieldDefaults;

import java.util.List;

/**
 * Base of the external views, the tables loaded from CSV rather than from SAP: a subclass declares its key and
 * its service name. Jackson leaves the declaration getters out of the record.
 */
@Data
@FieldDefaults(level = AccessLevel.PRIVATE)
@JsonIgnoreProperties({"primaryKeyProperties", "serviceName"})
public abstract class BaseExternalView {

    /**
     * The key declaration of the view: the Java field names whose values form the record key, in key order.
     * An empty list (or {@code null}) keys the view by a hash of the whole record, so two versions of one row get
     * two keys.
     *
     * @return the Java field names of the key, in order; empty for a view keyed by a hash of the whole record
     */
    @JsonIgnore
    public abstract List<String> getPrimaryKeyProperties();

    /**
     * The switch name of the view: its beans are conditional on the property
     * {@code <service name>.enabled}.
     *
     * @return the property prefix, such as {@code monitoring}
     */
    @JsonIgnore
    public abstract String getServiceName();

}
