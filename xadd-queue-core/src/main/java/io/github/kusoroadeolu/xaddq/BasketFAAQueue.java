package io.github.kusoroadeolu.xaddq;

import io.github.kusoroadeolu.atomica.PaddedAtomicRef;
import io.github.kusoroadeolu.atomica.VarHandleUtils;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Objects;

//My customized variant of the paper "The Baskets Queue"
//which rather than an implicit basket structure
// uses a logical basket consisting of a fixed size and 2 indexes for enqueuers and dequeuers

public class BasketFAAQueue<E> implements ConcurrentQueue<E> {

    final PaddedAtomicRef<Node<E>> tailRef;
    final PaddedAtomicRef<Node<E>> headRef;

    static final int CELLS_SIZE = 16, BACKOFF_SPINS = 16;
    static final Object
             // basket field was cas'd from null to deleted, one way to mark a node as deleted
            BROKEN_CELL = new Object(), // cell index was cas'd by a dequeuer from null to broken, in the case of a slow arriving enqueuer
            BROKEN_ITEM = new Object();

    static final Basket<?> BROKEN_BASKET = new Basket<>(null);

    public BasketFAAQueue() {
        var node = new Node<E>(null);
        tailRef = new PaddedAtomicRef<>(node);
        headRef = new PaddedAtomicRef<>(node);
    }
    //Sentinel head can never hold a live item
    @Override
    public boolean enqueue(E e) {
        Node<E> node = new Node<>(Objects.requireNonNull(e));
        outer: for (;;) {
            Node<E> tail = tailRef.getVolatile();
            Node<E> next = tail.next;
            if (next == null) {
                if (tail.casNext(null, node)) {
                    tailRef.compareAndSet(tail, node);
                    break;
                }

                Node<E> n = tail.next;
                Basket<E> basket = n.basket;
                if (basket == null) {
                    if ((basket = (n.cmpXchg(null, new Basket<>(e)))) == null) break;
                }

                if (basket == BROKEN_BASKET) {
                    continue;
                }


                for (;;) {
                    int producerIndex = basket.fetchAndAddProducerIndex();
                    if (Basket.isDeletedBitSet(producerIndex)) continue outer;
                    int producerCellIndex = Basket.decodeCellIndex(producerIndex);
                    if (producerCellIndex >= CELLS_SIZE) continue outer;
                    if (basket.putIntoCell(producerCellIndex, e)) break outer;
                }

            }
            else
                tailRef.compareAndSet(tail, next);

        }

        return true;
    }

    @Override
    public E dequeue() {
        Object seen;
        for (;;) {
            Node<E> head = headRef.getVolatile();
            Node<E> next = head.next;

            // Item -> Basket -> retry if fail
            Object item = head.item;

            if (item != null || next == null) { //if not sentinel node or is end of list
                if (item != BROKEN_ITEM && head.casItem(item, BROKEN_ITEM)) {
                    seen = item;
                    break;
                }

                seen = tryDequeueFromBasket(head);

                if ((next == null && (next = head.next) == null) || seen != null)
                    break;
            }

            headRef.compareAndSet(head, next);
        }

        return (E) seen;
    }

    Object tryDequeueFromBasket(Node<E> node) {
        Basket<E> basket = node.basket;
        if (basket == null){
            if ((basket = node.cmpXchg(null, brokenBasket())) == null) return null;
        }

        if (basket == brokenBasket()) return null;

        int producerIndex = basket.producerIndex;

        if (!Basket.isDeletedBitSet(producerIndex)) {
         //   for (int i = BACKOFF_SPINS; i >= 0; --i) Thread.onSpinWait(); //backoff, to let producers make a bit of progress
            for (;;) {
                producerIndex = basket.producerIndex;
                if (Basket.isDeletedBitSet(producerIndex)) break;
                int seenCellIndex = Math.min(Basket.decodeCellIndex(producerIndex), CELLS_SIZE);
                if (basket.casProducerIndex(producerIndex, producerIndex = Basket.encodeDeletedBitAndFrozenIndex(producerIndex, seenCellIndex))) break;
            }
        }

        for (;;) {
            int frozenProducerCellIndex = Basket.decodeFrozenIndex(producerIndex);

            int consumerCellIndex = basket.fetchAndAddConsumerIndex();
            if (consumerCellIndex >= frozenProducerCellIndex) {
                node.cmpXchg(basket, brokenBasket());
                return null;
            }

            Object cell = basket.getItemAtCell(consumerCellIndex);

            if (cell != null
                    || (cell = basket.xchgCell(consumerCellIndex, BROKEN_CELL)) != null)
                return cell;

        }
    }


    Basket<E> brokenBasket() {
        return (Basket<E>) BROKEN_BASKET;
    }
    //that has already claimed its index but hasn't enqueued yet

    static class Node<E> {
        volatile Object item; //cas'd to claim
        volatile Basket<E> basket; //null on initialization,
        volatile Node<E> next;

        Node(E item) {
            ITEM.set(this, item);
        }

        boolean casItem(Object from, Object to) {
            return ITEM.compareAndSet(this, from, to);
        }

        Basket<E> cmpXchg(Basket<E> from, Basket<E> to) {
            return (Basket<E>) BASKET.compareAndExchange(this, from, to);
        }

        boolean casNext(Node<E> from, Node<E> to) {
            return NEXT.compareAndSet(this, from, to);
        }

        public static final VarHandle ITEM = VarHandleUtils.elementVarHandle(MethodHandles.lookup(), "item", Object.class);
        public static final VarHandle BASKET = VarHandleUtils.elementVarHandle(MethodHandles.lookup(), "basket", Basket.class);
        public static final VarHandle NEXT = VarHandleUtils.elementVarHandle(MethodHandles.lookup(), "next", Node.class);
    }

    static class Basket<E> {
        Object[] cells;
        volatile int producerIndex;
        int consumerIndex;

        final static int
                FROZEN_INDEX_MASK = 0b01111100000000000000000000000000,
                CELL_INDEX_MASK = 0b00000011111111111111111111111111;

        final static int DELETED_BIT_SHIFT = 31,
                FROZEN_INDEX_SHIFT = 26;

        Basket(E item) {
            cells = new Object[CELLS_SIZE];
            cells[0] = item;
            PRODUCER_INDEX.set(this, 1);
        }

        boolean putIntoCell(int index, E e) {
            return index < CELLS_SIZE && getItemAtCell(index) != BROKEN_CELL && casCell(index, null, e);
        }

        Object getItemAtCell(int index) {
            return CELLS.getAcquire(cells, index);
        }

        Object xchgCell(int index, Object item) {
            return CELLS.getAndSet(cells, index, item);
        }

        boolean casCell(int index, Object from, Object to) {
            return CELLS.compareAndSet(cells, index, from, to);
        }

        int fetchAndAddProducerIndex() {
            return (int) PRODUCER_INDEX.getAndAdd(this, 1);
        }

        int fetchAndAddConsumerIndex() {
            return (int) CONSUMER_INDEX.getAndAdd(this, 1);
        }

        //returns the combined values
        static int encodeDeletedBitAndFrozenIndex(int index, int seenIndex) {
            return (index | (1 << DELETED_BIT_SHIFT)) | seenIndex << FROZEN_INDEX_SHIFT;
        }

        static int decodeFrozenIndex(int index) {
            return (index & FROZEN_INDEX_MASK) >>> FROZEN_INDEX_SHIFT;
        }

        static int decodeCellIndex(int index) {
            return index & CELL_INDEX_MASK;
        }

        static boolean isDeletedBitSet(int index) {
            return index < 0;
        }

        public boolean casProducerIndex(int from, int to) {
            return PRODUCER_INDEX.compareAndSet(this, from, to);
        }

        public static final VarHandle PRODUCER_INDEX = VarHandleUtils.elementVarHandle(MethodHandles.lookup(), "producerIndex", int.class);
        public static final VarHandle CONSUMER_INDEX = VarHandleUtils.elementVarHandle(MethodHandles.lookup(), "consumerIndex", int.class);
        public static final VarHandle CELLS = MethodHandles.arrayElementVarHandle(Object[].class);


    }
}
