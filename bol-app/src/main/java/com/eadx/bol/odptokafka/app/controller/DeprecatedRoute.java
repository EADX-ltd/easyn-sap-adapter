package com.eadx.bol.odptokafka.app.controller;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a handler method that serves an old route kept as an alias of its resource-style successor.
 * Its answers carry the {@code Deprecation} header set by {@link DeprecationHeaderConfig}; the README
 * section "REST routes: old and new" names each successor.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface DeprecatedRoute {
}
