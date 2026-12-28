package io.github.kusoroadeolu.xaddq;

import io.github.kusoroadeolu.afc.AggregatingXadd;
import io.github.kusoroadeolu.atomica.PaddedAtomicInt64;

public interface Xadd {
        long fetchAndIncrement();
        long value();
        boolean compareAndSwap(long t, long h);

        enum Kind {
        XADD, AGG_XADD
        }

         static Xadd ofKind(Kind kind) {
            return switch (kind) {
                case AGG_XADD -> new AggXadd();
                case XADD -> new DefaultXadd();
            };
        }

    static class AggXadd implements Xadd {
        final AggregatingXadd xadd = new AggregatingXadd(true);

        @Override
        public long fetchAndIncrement() {
            return xadd.fetchAndIncrement();
        }

        @Override
        public long value() {
            return xadd.get();
        }

        @Override
        public boolean compareAndSwap(long t, long h) {
            return xadd.compareAndSet(t, h);
        }
    }


    static class DefaultXadd extends PaddedAtomicInt64 implements Xadd {


        public long fetchAndIncrement() {
            return fetchAndAdd(1);
        }

        @Override
        public long value() {
            return getVolatile();
        }

        @Override
        public boolean compareAndSwap(long t, long h) {
            return compareAndSet(t, h);
        }


    }
}