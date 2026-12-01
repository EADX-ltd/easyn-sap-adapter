package com.eadx.bol.odptokafka.adapter.mapper.base;

/**
 * A mapper whose Avro and DTO types are the same: conversions and clones answer their argument, the default type
 * conversions of {@link AvroDtoMapper} run as written. A hand-written fake instead of a mock; the copy and patch
 * methods are not used by the tests that take it and fail if called.
 *
 * @param <T> the record type, Avro and DTO alike
 */
public class IdentityAvroDtoMapper<T> implements AvroDtoMapper<T, T> {

    @Override
    public T avroToDto(T avro) {
        return avro;
    }

    @Override
    public T dtoToAvro(T dto) {
        return dto;
    }

    @Override
    public T cloneAvro(T in) {
        return in;
    }

    @Override
    public T cloneDto(T in) {
        return in;
    }

    @Override
    public void copyAvro(T existingAvro, T deltaAvro) {
        throw unused();
    }

    @Override
    public void copyDto(T target, T source) {
        throw unused();
    }

    @Override
    public void patchAvro(T existingAvro, T deltaAvro) {
        throw unused();
    }

    @Override
    public void patchDto(T target, T source) {
        throw unused();
    }

    @Override
    public void patchDtoToAvro(T target, T source) {
        throw unused();
    }

    @Override
    public void patchAvroToDto(T target, T source) {
        throw unused();
    }

    @Override
    public void copyDtoToAvro(T target, T source) {
        throw unused();
    }

    @Override
    public void copyAvroToDto(T target, T source) {
        throw unused();
    }

    private static UnsupportedOperationException unused() {
        return new UnsupportedOperationException("not used by the tests that take this mapper");
    }
}
