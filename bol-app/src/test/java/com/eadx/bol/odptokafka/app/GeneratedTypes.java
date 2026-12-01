package com.eadx.bol.odptokafka.app;

/**
 * The one typed view of an object whose class the tests reach by reflection: per-table classes (mapper, key
 * extractor, producer) and proxies of generic interfaces. The erasure is checked at run
 * time; the type arguments are the caller's statement, since the class is not known when the test compiles.
 */
public final class GeneratedTypes {

    private GeneratedTypes() {
    }

    public static <T> T typed(Object instance, Class<? super T> erasure) {
        @SuppressWarnings("unchecked") // reason: the type arguments of a reflectively built class are erased; erasure.cast checks the rest
        T typed = (T) erasure.cast(instance);
        return typed;
    }
}
