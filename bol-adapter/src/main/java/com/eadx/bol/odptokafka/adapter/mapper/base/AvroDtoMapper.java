package com.eadx.bol.odptokafka.adapter.mapper.base;

import org.mapstruct.BeanMapping;
import org.mapstruct.MappingTarget;
import org.mapstruct.NullValuePropertyMappingStrategy;
import org.mapstruct.control.DeepClone;

import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

/**
 * The MapStruct mapper between a table's Avro record and its DTO, the contract every per-table mapper
 * implements: convert, deep-clone, copy (every property, nulls included) and patch (non-null properties only).
 * Nested values are deep-copied, never shared. The default methods are the type conversions MapStruct applies
 * between the two sides; each maps {@code null} to {@code null}.
 *
 * @param <AVRO> the Avro record type of the table
 * @param <DTO>  the DTO type of the table
 */
public interface AvroDtoMapper<AVRO, DTO> {
    /**
     * Converts an Avro record into a new DTO.
     *
     * @param avro the record
     * @return a new DTO holding the record's values; {@code null} for a {@code null} record
     */
    DTO avroToDto(AVRO avro);

    /**
     * Converts a DTO into a new Avro record; the producer sends what this returns.
     *
     * @param dto the DTO
     * @return a new Avro record holding the DTO's values; {@code null} for a {@code null} DTO
     */
    AVRO dtoToAvro(DTO dto);

    /**
     * Deep copy of an Avro record: nested objects and collections are copied, not shared.
     *
     * @param in the record to copy
     * @return the copy; {@code null} for {@code null}
     */
    @BeanMapping(mappingControl = DeepClone.class)
    AVRO cloneAvro(AVRO in);

    /**
     * Deep copy of a DTO: nested objects and collections are copied, not shared.
     *
     * @param in the DTO to copy
     * @return the copy; {@code null} for {@code null}
     */
    @BeanMapping(mappingControl = DeepClone.class)
    DTO cloneDto(DTO in);

    /**
     * Overwrites every property of {@code existingAvro} with the one of {@code deltaAvro}, a {@code null} included.
     *
     * @param existingAvro the record changed in place
     * @param deltaAvro    the record whose values are deep-copied in
     */
    @BeanMapping(mappingControl = DeepClone.class)
    void copyAvro(@MappingTarget AVRO existingAvro, AVRO deltaAvro);

    /**
     * Overwrites every property of {@code target} with the one of {@code source}, a {@code null} included.
     *
     * @param target the DTO changed in place
     * @param source the DTO whose values are deep-copied in
     */
    @BeanMapping(mappingControl = DeepClone.class)
    void copyDto(@MappingTarget DTO target, DTO source);

    /**
     * Copies the non-null properties of {@code deltaAvro} onto {@code existingAvro}; a {@code null} in the delta
     * leaves the existing value.
     *
     * @param existingAvro the record changed in place
     * @param deltaAvro    the record whose non-null values are deep-copied in
     */
    @BeanMapping(nullValuePropertyMappingStrategy = NullValuePropertyMappingStrategy.IGNORE, mappingControl = DeepClone.class)
    void patchAvro(@MappingTarget AVRO existingAvro, AVRO deltaAvro);

    /**
     * Copies the non-null properties of {@code source} onto {@code target}; a {@code null} in the source leaves the
     * target's value.
     *
     * @param target the DTO changed in place
     * @param source the DTO whose non-null values are deep-copied in
     */
    @BeanMapping(nullValuePropertyMappingStrategy = NullValuePropertyMappingStrategy.IGNORE, mappingControl = DeepClone.class)
    void patchDto(@MappingTarget DTO target, DTO source);

    /**
     * Converts the non-null properties of a DTO onto an Avro record; a {@code null} in the DTO leaves the record's
     * value.
     *
     * @param target the record changed in place
     * @param source the DTO whose non-null values are converted in
     */
    @BeanMapping(nullValuePropertyMappingStrategy = NullValuePropertyMappingStrategy.IGNORE, mappingControl = DeepClone.class)
    void patchDtoToAvro(@MappingTarget AVRO target, DTO source);

    /**
     * Converts the non-null properties of an Avro record onto a DTO; a {@code null} in the record leaves the DTO's
     * value.
     *
     * @param target the DTO changed in place
     * @param source the record whose non-null values are converted in
     */
    @BeanMapping(nullValuePropertyMappingStrategy = NullValuePropertyMappingStrategy.IGNORE, mappingControl = DeepClone.class)
    void patchAvroToDto(@MappingTarget DTO target, AVRO source);

    /**
     * Converts every property of a DTO onto an Avro record, a {@code null} included.
     *
     * @param target the record changed in place
     * @param source the DTO whose values are converted in
     */
    @BeanMapping(mappingControl = DeepClone.class)
    void copyDtoToAvro(@MappingTarget AVRO target, DTO source);

    /**
     * Converts every property of an Avro record onto a DTO, a {@code null} included.
     *
     * @param target the DTO changed in place
     * @param source the record whose values are converted in
     */
    @BeanMapping(mappingControl = DeepClone.class)
    void copyAvroToDto(@MappingTarget DTO target, AVRO source);

    /**
     * Reads the remaining bytes of an Avro {@code bytes} value into a new array; the buffer's position is left as
     * it is.
     *
     * @param value the Avro value
     * @return the bytes; {@code null} for {@code null}, never an empty array in its place
     */
    @SuppressWarnings("PMD.ReturnEmptyCollectionRatherThanNull")
    default byte[] map(ByteBuffer value) {
        if (value != null) {
            byte[] bytes = new byte[value.remaining()];
            value.duplicate().get(bytes);
            return bytes;
        }
        return null;
    }

    /**
     * Wraps a byte array as an Avro {@code bytes} value without copying it: the buffer shares the array.
     *
     * @param value the bytes
     * @return the wrapping buffer; {@code null} for {@code null}
     */
    default ByteBuffer map(byte[] value) {
        if (value != null) {
            return ByteBuffer.wrap(value);
        }
        return null;
    }

    /**
     * The local date-time of an offset date-time: the offset is dropped, the clock time is not shifted to UTC.
     *
     * @param offsetDateTime the value with offset
     * @return its local date-time; {@code null} for {@code null}
     */
    default LocalDateTime map(OffsetDateTime offsetDateTime) {
        return offsetDateTime != null ? offsetDateTime.toLocalDateTime() : null;
    }

    /**
     * Reads a local date-time as UTC.
     *
     * @param value the local date-time
     * @return the same clock time at offset {@code Z}; {@code null} for {@code null}
     */
    default OffsetDateTime map(LocalDateTime value) {
        return value != null ? value.atOffset(ZoneOffset.UTC) : null;
    }

    /**
     * Widens a short to an integer.
     *
     * @param value the short
     * @return the same number; {@code null} for {@code null}
     */
    default Integer map(Short value) {
        return value != null ? Integer.valueOf(value) : null;
    }

    /**
     * Narrows an integer to a short, refusing to truncate.
     *
     * @param value the integer
     * @return the same number; {@code null} for {@code null}
     * @throws ArithmeticException if the value lies outside the range of {@code Short}; the message names the value
     */
    default Short map(Integer value) {
        if (value == null) {
            return null;
        }
        short narrowed = value.shortValue();
        if (narrowed != value) {
            throw new ArithmeticException("integer overflow: value " + value + " does not fit a Short");
        }
        return narrowed;
    }

}
