package com.cyberassembly.model.concurrency;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Recurs passiu compartit que gestiona les N estacions físiques de soldadura.
 *
 * Mecanisme 1 de sincronització:
 * - Feim servir un Semaphore comptador just (new Semaphore(N, true)) per controlar
 *   l'aforament màxim simultani d'estacions disponibles sense inanició.
 * - També empram un bloc synchronized ràpid damunt un monitor dedicat (lockArray)
 *   que protegeix únicament la lectura i l'escriptura atòmica de l'array intern d'estats.
 */
public class CentralSoldadura {

    /**
     * Instantània immutable de l'estat d'una estació física per mostrar-la amb seguretat al dashboard.
     */
    public record SnapshotEstacion(int numero, EstadoEstacion estado, String ocupante) {
    }

    private final int numEstaciones;
    private final Semaphore semaforoEstaciones;
    private final EstadoEstacion[] estados;
    private final String[] robotOcupante;
    private final Object lockArray = new Object();

    private int totalSoldadurasCompletadas = 0;
    private int totalAveriasDetectadas = 0;
    private int totalReparacionesCompletadas = 0;
    private int totalAveriasCanceladas = 0;

    public CentralSoldadura(int numEstaciones) {
        if (numEstaciones <= 0) {
            throw new IllegalArgumentException("El número de estaciones debe ser mayor que 0.");
        }
        this.numEstaciones = numEstaciones;
        this.semaforoEstaciones = new Semaphore(numEstaciones, true);
        this.estados = new EstadoEstacion[numEstaciones];
        this.robotOcupante = new String[numEstaciones];
        Arrays.fill(this.estados, EstadoEstacion.LIBRE);
    }

    /**
     * Assigna una estació física lliure al robot que la demana.
     *
     * @param nombreRobot identificador del robot que ocuparà l'estació
     * @return índex intern (0..N-1) de l'estació assignada
     * @throws InterruptedException si interrompen el robot mentre espera un permís
     */
    public int ocuparEstacion(String nombreRobot) throws InterruptedException {
        // SECCIÓ CRÍTICA (Aforament). Semaphore comptador just (N, true).
        // Evitam superar l'aforament físic de N estacions i garantim ordre FIFO sense inanició (starvation).
        // Ho feim sempre FORA de synchronized(lockArray) per no provocar un deadlock retenint el monitor mentre es bloqueja.
        semaforoEstaciones.acquire();

        int indiceAsignado = -1;
        // SECCIÓ CRÍTICA (Selecció atòmica). Synchronized ràpid damunt el monitor dedicat lockArray.
        // Evitam condicions de cursa (check-then-act) si dos robots travessen el semàfor al mateix mil·lisegon
        // i intenten triar exactament la mateixa estació física lliure.
        synchronized (lockArray) {
            for (int i = 0; i < numEstaciones; i++) {
                if (estados[i] == EstadoEstacion.LIBRE) {
                    estados[i] = EstadoEstacion.OCUPADA;
                    robotOcupante[i] = nombreRobot;
                    indiceAsignado = i;
                    break;
                }
            }
        }

        if (indiceAsignado == -1) {
            // Protecció defensiva si mai es rompés l'invariant: no deixam escapar el permís obtingut.
            semaforoEstaciones.release();
            throw new IllegalStateException("Invariante violado: permiso concedido sin estación LIBRE disponible.");
        }
        return indiceAsignado;
    }

    /**
     * Allibera una estació ocupada tot d'una que el robot acaba de soldar.
     *
     * @param indice índex intern (0..N-1) de l'estació ocupada
     */
    public void liberarEstacion(int indice) {
        validarIndice(indice);
        boolean liberada = false;

        // SECCIÓ CRÍTICA (Actualització abans del release). Synchronized ràpid damunt lockArray.
        // Marcam l'estació com a LIBRE ABANS de cridar release() per establir una relació happens-before:
        // així qualsevol robot que es desperti a acquire() trobarà segur almanco una estació LIBRE dins l'array.
        synchronized (lockArray) {
            if (estados[indice] == EstadoEstacion.OCUPADA) {
                estados[indice] = EstadoEstacion.LIBRE;
                robotOcupante[indice] = null;
                totalSoldadurasCompletadas++;
                liberada = true;
            }
        }

        if (liberada) {
            semaforoEstaciones.release();
        }
    }

    /**
     * Opció B (Sensor d'Avaries): intenta agafar de manera no bloquejant una estació lliure
     * i marcar-la com a AVERIADA, retenint el seu permís dins el semàfor perquè cap robot hi pugui entrar.
     *
     * @return índex de l'estació avariada (0..N-1), o -1 si en aquest moment no n'hi ha cap de lliure
     */
    public int intentarAveriarEstacionLibre() {
        // SECCIÓ CRÍTICA (Adquisició no bloquejant). Semaphore.tryAcquire().
        // Evitam bloquejar el fil dimoni sensor si totes les estacions estan ocupades o avariades,
        // i retenim el permís del semàfor perquè cap robot pugui accedir a l'estació espatllada.
        if (!semaforoEstaciones.tryAcquire()) {
            return -1;
        }

        int indiceAveriado = -1;
        // SECCIÓ CRÍTICA (Marcatge atòmic d'avaria). Synchronized ràpid damunt lockArray.
        // Evitam condicions de cursa amb robots que estiguin cercant una estació lliure en paral·lel.
        synchronized (lockArray) {
            List<Integer> libres = new ArrayList<>();
            for (int i = 0; i < numEstaciones; i++) {
                if (estados[i] == EstadoEstacion.LIBRE) {
                    libres.add(i);
                }
            }
            if (!libres.isEmpty()) {
                indiceAveriado = libres.get(ThreadLocalRandom.current().nextInt(libres.size()));
                estados[indiceAveriado] = EstadoEstacion.AVERIADA;
                robotOcupante[indiceAveriado] = "AVERIA";
                totalAveriasDetectadas++;
            }
        }

        if (indiceAveriado == -1) {
            semaforoEstaciones.release();
        }
        return indiceAveriado;
    }

    /**
     * Opció B (Tècnic de Manteniment): torna una estació avariada a l'estat LIBRE
     * dins el bloc sincronitzat i just després allibera el permís retingut dins el semàfor.
     *
     * @param indice índex intern (0..N-1) de l'estació reparada
     */
    public void repararEstacion(int indice) {
        validarIndice(indice);
        boolean reparada = false;

        // SECCIÓ CRÍTICA (Restauració després de reparar). Synchronized ràpid damunt lockArray.
        // Garantim la visibilitat de l'estat LIBRE abans d'alliberar el permís del semàfor als robots que esperen.
        synchronized (lockArray) {
            if (estados[indice] == EstadoEstacion.AVERIADA) {
                estados[indice] = EstadoEstacion.LIBRE;
                robotOcupante[indice] = null;
                totalReparacionesCompletadas++;
                reparada = true;
            }
        }

        if (reparada) {
            semaforoEstaciones.release();
        }
    }

    /**
     * Cancel·la una avaria pendent durant una interrupció o un tancament ordenat sense comptar-la com a reparació.
     * D'aquesta manera evitam perdre permisos del semàfor en aturar la fàbrica.
     *
     * @param indice índex intern (0..N-1) de l'estació avariada
     */
    public void cancelarAveria(int indice) {
        validarIndice(indice);
        boolean cancelada = false;

        synchronized (lockArray) {
            if (estados[indice] == EstadoEstacion.AVERIADA) {
                estados[indice] = EstadoEstacion.LIBRE;
                robotOcupante[indice] = null;
                totalAveriasCanceladas++;
                cancelada = true;
            }
        }

        if (cancelada) {
            semaforoEstaciones.release();
        }
    }

    /**
     * Obté una instantània consistent de totes les estacions per pintar-les al dashboard.
     *
     * @return array immutable amb l'estat actual de cada estació
     */
    public SnapshotEstacion[] obtenerSnapshot() {
        // SECCIÓ CRÍTICA (Lectura consistent). Synchronized damunt lockArray.
        // Evitam posibles lectures incoherents (torn reads) on l'estat i el nom del robot ocupant no coincideixin.
        synchronized (lockArray) {
            SnapshotEstacion[] snapshot = new SnapshotEstacion[numEstaciones];
            for (int i = 0; i < numEstaciones; i++) {
                snapshot[i] = new SnapshotEstacion(i + 1, estados[i], robotOcupante[i]);
            }
            return snapshot;
        }
    }

    public int getNumEstaciones() {
        return numEstaciones;
    }

    public int getPermisosDisponibles() {
        return semaforoEstaciones.availablePermits();
    }

    public int getTotalSoldadurasCompletadas() {
        synchronized (lockArray) {
            return totalSoldadurasCompletadas;
        }
    }

    public int getTotalAveriasDetectadas() {
        synchronized (lockArray) {
            return totalAveriasDetectadas;
        }
    }

    public int getTotalReparacionesCompletadas() {
        synchronized (lockArray) {
            return totalReparacionesCompletadas;
        }
    }

    public int getTotalAveriasCanceladas() {
        synchronized (lockArray) {
            return totalAveriasCanceladas;
        }
    }

    private void validarIndice(int indice) {
        if (indice < 0 || indice >= numEstaciones) {
            throw new IllegalArgumentException("Índice de estación fuera de rango: " + indice);
        }
    }
}
