package com.eadx.bol.odptokafka.app.replay;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Wraps the real producer in a {@link Proxy} over all its interfaces: every call is delegated, and the size
 * of the list each {@code sendBatch} call receives is recorded at the moment of the call (the load clears the list
 * after the flush). The batch boundary is visible here and not at the Kafka template.
 */
final class RecordingProducer implements InvocationHandler {

    private final Object delegate;
    final List<Integer> batchSizes = Collections.synchronizedList(new ArrayList<>());

    private RecordingProducer(Object delegate) {
        this.delegate = delegate;
    }

    /** A recorder around {@code producer}; {@link #proxy()} is what the ServiceImpl receives. */
    static RecordingProducer around(Object producer) {
        return new RecordingProducer(producer);
    }

    Object proxy() {
        Set<Class<?>> interfaces = new LinkedHashSet<>();
        for (Class<?> c = delegate.getClass(); c != null; c = c.getSuperclass()) {
            Collections.addAll(interfaces, c.getInterfaces());
        }
        return Proxy.newProxyInstance(delegate.getClass().getClassLoader(), interfaces.toArray(new Class<?>[0]), this);
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        if (method.getName().equals("sendBatch") && args != null && args.length > 0 && args[0] instanceof List<?> batch) {
            batchSizes.add(batch.size());
        }
        try {
            return method.invoke(delegate, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
