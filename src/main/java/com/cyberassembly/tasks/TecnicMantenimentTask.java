package com.cyberassembly.tasks;

import com.cyberassembly.model.concurrency.CentralSoldadura;
import com.cyberassembly.model.concurrency.SupervisorCentral;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Opció Extra B — Tècnic de Manteniment.
 *
 * Resta bloquejat dins la BlockingQueue d'avaries sense consumir CPU, respecta les
 * aturades d'emergència del SupervisorCentral, simula la reparació i torna l'estació
 * a l'estat LIBRE alliberant el permís del semàfor de CentralSoldadura.
 */
public class TecnicMantenimentTask implements Runnable {

    private final String nombre;
    private final CentralSoldadura centralSoldadura;
    private final BlockingQueue<Integer> colaAverias;
    private final SupervisorCentral supervisor;
    private final long tiempoReparacionMinMs;
    private final long tiempoReparacionMaxMs;

    private volatile String estadoActual = "En guardia (esperando averias)";
    private volatile int reparacionesCompletadas = 0;

    public TecnicMantenimentTask(
            String nombre,
            CentralSoldadura centralSoldadura,
            BlockingQueue<Integer> colaAverias,
            SupervisorCentral supervisor,
            long tiempoReparacionMinMs,
            long tiempoReparacionMaxMs
            ) 
    {
        this.nombre = nombre;
        this.centralSoldadura = centralSoldadura;
        this.colaAverias = colaAverias;
        this.supervisor = supervisor;
        this.tiempoReparacionMinMs = tiempoReparacionMinMs;
        this.tiempoReparacionMaxMs = tiempoReparacionMaxMs;
    }

    @Override
    public void run() {
        try {
            while (supervisor.isFabricaActiva() && !Thread.currentThread().isInterrupted()) {
                estadoActual = "En guardia (esperando averias)";

                // SECCIÓ CRÍTICA (Consumidor d'avaries). BlockingQueue.take().
                // Espera bloquejant sense busy-waiting fins que SensorAvariesTask encoli una estació avariada.
                int indiceEstacion = colaAverias.take();
                boolean gestionada = false;
                try {
                    // Integració completa amb el monitor de seguretat. El tècnic també s'atura si hi ha alerta.
                    supervisor.comprobarSeguridad();
                    if (!supervisor.isFabricaActiva()) {
                        centralSoldadura.cancelarAveria(indiceEstacion);
                        gestionada = true;
                        break;
                    }

                    estadoActual = "Reparando Est.#" + (indiceEstacion + 1);
                    long duracionReparacion = ThreadLocalRandom.current()
                            .nextLong(tiempoReparacionMinMs, tiempoReparacionMaxMs + 1);
                    Thread.sleep(duracionReparacion);

                    supervisor.comprobarSeguridad();
                    if (!supervisor.isFabricaActiva()) {
                        centralSoldadura.cancelarAveria(indiceEstacion);
                        gestionada = true;
                        break;
                    }

                    // Tornam l'estació a LIBRE dins synchronized(lockArray) i executam release() al Semaphore.
                    centralSoldadura.repararEstacion(indiceEstacion);
                    gestionada = true;
                    reparacionesCompletadas++;
                    estadoActual = "Est.#" + (indiceEstacion + 1) + " reparada (total: " + reparacionesCompletadas + ")";
                } catch (InterruptedException e) {
                    if (!gestionada) {
                        // Evitam perdre el permís del semàfor si la fàbrica es tanca enmig d'una reparació.
                        centralSoldadura.cancelarAveria(indiceEstacion);
                    }
                    throw e;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            estadoActual = "Fuera de servicio";
        }
    }

    public String getNombre() {
        return nombre;
    }

    public String getEstadoActual() {
        return estadoActual;
    }

    public int getReparacionesCompletadas() {
        return reparacionesCompletadas;
    }
}
