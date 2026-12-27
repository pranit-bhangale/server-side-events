package org.github.sse.logging.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Annotate a Spring bean method to log its SSE stream lifecycle with a custom name and optional
 * per-item produced/consumed sequence entries when {@code sse.logging.enabled=true}.
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface StreamLog {

    /**
     * Logical name shown in stream log entries.
     */
    String value();

    /**
     * Whether to log every produced and consumed event sequence number.
     */
    boolean items() default false;
}
