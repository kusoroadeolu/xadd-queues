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

    static final int CELLS_SIZE = 4;
    static final Object
            BROKEN_CELL = new Object(), // cell index was cas'd by a dequeuer from null to broken, in the case of a slow arriving enqueuer
            BROKEN_ITEM = null;              // basket field was cas'd from null | basket to broken, one way to mark a node as deleted


    static final Basket<?> BROKEN_BASKET = new Basket<>(null);

    public BasketFAAQueue() {
        //Sentinel head can never hold a live item
        var node = new Node<>(BROKEN_ITEM, brokenBasket());
        tailRef = new PaddedAtomicRef<>(node);
        headRef = new PaddedAtomicRef<>(node);
    }
    @Override
    public boolean enqueue(E e) {
        Node<E> node = new Node<>(Objects.requireNonNull(e));
        outer: for (Node<E> t = tailRef.getVolatile(), p = t, q;;) {
            q = p.next;
            if (q == null) {
                if (p.casNext(null, node)) {
                    tailRef.compareAndSet(t, node);
                    break;
                }

                q = p.next; //node of thread we collided with

                if (q == p) {
                    p = (t == (t = tailRef.getVolatile())) ? headRef.getVolatile() : t;
                    continue; //self link; restart
                }

                Basket<E> basket = q.basket;

                if (basket == null) {
                    if ((basket = (q.cmpXchg(null, new Basket<>(e)))) == null) break;
                }

                if (basket != brokenBasket()) {
                    for (;;) {
                        int producerIndex = basket.fetchAndIncrementProducerIndex();
                        if (Basket.isDeletedBitSet(producerIndex)) break;
                        int producerCellIndex = Basket.decodeCellIndex(producerIndex);
                        if (producerCellIndex >= CELLS_SIZE) break;
                        if (basket.putIntoCell(producerCellIndex, e)) break outer;
                    }
                }



            } else if (p == q) {
                p = (t == (t = tailRef.getVolatile())) ? headRef.getVolatile() : t;
                continue;
            }

            p = q; //ideally in the case of a restart,
            // we shouldn't walk the whole list when we
            //don't have to
            //should definitely improve this
        }

        return true;
    }

    @Override
    public E dequeue() {
        Object seen = null;
        outer: for (;;) {
            Node<E> h = headRef.getVolatile();
            for (Node<E> p = h, q;; ) {
                Object item = p.item;

                if (item != BROKEN_ITEM && p.casItem(item, BROKEN_ITEM)) {
                    seen = item;

                    if (h != p)
                        headRef.compareAndSet(h, p);

                    break outer;
                }

                Basket<E> basket = p.basket;

                if (basket != brokenBasket()) {
                    seen = tryDequeueFromBasket(p, basket);
                    if (seen != null)
                        break outer;
                }

                if ((q = p.next) == null) {
                    if (h != p)
                        headRef.compareAndSet(h, p);
                    break outer;
                }

                if (p == q) {
                    continue outer;
                }

                if (h != p) {
                    if (headRef.compareAndSet(h, q)) {
                       p.selfLink();
                    }
                }

                p = q;
            }
        }

        return (E) seen;
    }

    Object tryDequeueFromBasket(Node<E> node, Basket<E> basket) {
        if (basket == null){
            if ((basket = node.cmpXchg(null, brokenBasket())) == null || basket == brokenBasket())
                return null;
        }

        int producerIndex = basket.producerIndex;

        if (!Basket.isDeletedBitSet(producerIndex)) {
            for (;;) {
                producerIndex = basket.producerIndex;
                if (Basket.isDeletedBitSet(producerIndex)) break;
                int seenCellIndex = Math.min(Basket.decodeCellIndex(producerIndex), CELLS_SIZE);
                if (basket.casProducerIndex(producerIndex, producerIndex = Basket.encodeDeletedBitAndFrozenIndex(producerIndex, seenCellIndex))) break;
            }
        }

        for (;;) {
            int frozenProducerCellIndex = Basket.decodeFrozenIndex(producerIndex);

            int consumerCellIndex = basket.fetchAndIncrementConsumerIndex();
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


        Node(Object item, Basket<E> basket) {
            BASKET.set(this, basket);
            ITEM.set(this, item);
        }

        Node(E item) {
            ITEM.set(this, item);
        }

        boolean casItem(Object from, Object to) {
            return ITEM.compareAndSet(this, from, to);
        }

        Basket<E> cmpXchg(Basket<E> from, Basket<E> to) {
            return (Basket<E>) BASKET.compareAndExchange(this, from, to);
        }

        void selfLink() {
            NEXT.setRelease(this, this);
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

        Basket(E cellItem) {
            cells = new Object[CELLS_SIZE];
            cells[0] = cellItem;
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

        int fetchAndIncrementProducerIndex() {
            return (int) PRODUCER_INDEX.getAndAdd(this, 1);
        }

        int fetchAndIncrementConsumerIndex() {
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
