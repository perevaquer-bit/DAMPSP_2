package com.cyberassembly.model.concurrency;

import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Recurs passiu compartit que modela la Cinta Transportadora de Bateries (buffer acotat Productor-Consumidor).
 *
 * Mecanisme 3 de sincronització:
 * Empram un ReentrantLock explícit amb dues cues d'espera separades (Condition):
 * cintaNoPlena per als productors (AGVs) i cintaNoBuida per als consumidors (Robots).
 */
public class CintaTransportadora {

    /**
     * Instantània immutable de l'estat de la cinta per consultar-la amb seguretat des del dashboard.
     */
    public record SnapshotCinta(int ocupacion, int capacidad, int totalDepositadas, int totalExtraidas) {
    }

    private final int capacidadMaxima;
    private final Queue<String> buffer;
    private final ReentrantLock lock = new ReentrantLock(true);
    private final Condition cintaNoPlena = lock.newCondition();
    private final Condition cintaNoBuida = lock.newCondition();

    private int totalDepositadas = 0;
    private int totalExtraidas = 0;

    public CintaTransportadora(int capacidadMaxima) {
        if (capacidadMaxima <= 0) {
            throw new IllegalArgumentException("La capacidad de la cinta debe ser mayor que 0.");
        }
        this.capacidadMaxima = capacidadMaxima;
        this.buffer = new ArrayDeque<>(capacidadMaxima);
    }

    /**
     * Posa una bateria damunt la cinta. Si la cinta està plena, suspèn l'AGV productor dins cintaNoPlena.
     *
     * @param idBateria identificador únic de la bateria
     * @throws InterruptedException si interrompen l'AGV mentre espera un lloc lliure
     */
    public void depositarBateria(String idBateria) throws InterruptedException {
        // SECCIÓ CRÍTICA (Productor). ReentrantLock + Condition cintaNoPlena.
        // Evitam el desbordament del buffer (overflow) i les condicions de cursa damunt l'ArrayDeque.
        lock.lock();
        try {
            // Bucle while obligatori (mai if). Ens protegeix contra despertars espuris (spurious wakeups)
            // i contra un altre AGV que ocupi el darrer forat abans que aquest fil recuperi el lock.
            while (buffer.size() == capacidadMaxima) {
                cintaNoPlena.await();
            }
            buffer.offer(idBateria);
            totalDepositadas++;
            // Despertam selectivament un robot consumidor dins la seva cua específica (evitam l'efecte thundering herd).
            cintaNoBuida.signal();
        } finally {
            // Alliberament obligatori del lock explícit per impedir un bloqueig irreversible del buffer.
            lock.unlock();
        }
    }

    /**
     * Treu una bateria de la cinta. Si la cinta està buida, suspèn el robot consumidor dins cintaNoBuida.
     *
     * @return identificador únic de la bateria extreta
     * @throws InterruptedException si interrompen el robot mentre espera una bateria
     */
    public String extraerBateria() throws InterruptedException {
        // SECCIÓ CRÍTICA (Consumidor): ReentrantLock + Condition cintaNoBuida.
        // Evitam lectures en buit (underflow / retorn null) i la corrupció concurrent de la cua.
        lock.lock();
        try {
            // Bucle while obligatori (mai if). Tornam a comprovar la condició després de qualque despertar espuri
            // o en cas que un altre robot consumidor hagi agafat abans la bateria.
            while (buffer.isEmpty()) {
                cintaNoBuida.await();
            }
            String bateria = buffer.poll();
            totalExtraidas++;
            // Despertam selectivament un AGV productor que espera lloc dins la cinta.
            cintaNoPlena.signal();
            return bateria;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Retorna una instantània atòmica i segura entre fils de l'ocupació i els totals de la cinta.
     *
     * @return snapshot consistent de la cinta
     */
    public SnapshotCinta obtenerSnapshot() {
        lock.lock();
        try {
            return new SnapshotCinta(buffer.size(), capacidadMaxima, totalDepositadas, totalExtraidas);
        } finally {
            lock.unlock();
        }
    }

    public int getCapacidadMaxima() {
        return capacidadMaxima;
    }
}
