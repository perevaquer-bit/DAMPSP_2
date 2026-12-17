package com.cyberassembly.tasks;

import com.cyberassembly.model.concurrency.CentralSoldadura;
import com.cyberassembly.model.concurrency.SupervisorCentral;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Opció Extra B — Fil Dimoni (DAEMON) Sensor d'Avaries.
 *
 * S'ha d'arrencar obligatòriament amb thread.setDaemon(true) abans de cridar start().
 * Periòdicament intenta avariar una estació lliure amb tryAcquire() damunt el semàfor de
 * CentralSoldadura (retenint-ne el permís) i encola el seu índex dins la BlockingQueue.
 */
public class SensorAvariesTask implements Runnable {

    private final String nombre;
    private final CentralSoldadura centralSoldadura;
    private final BlockingQueue<Integer> colaAverias;
    private final SupervisorCentral supervisor;
    private final long intervaloReintentoMinMs;
    private final long intervaloReintentoMaxMs;
    private final long enfriamientoTrasAveriaMinMs;
    private final long enfriamientoTrasAveriaMaxMs;

    private volatile String estadoActual = "Vigilando estaciones";
    private volatile int averiasProvocadas = 0;

    public SensorAvariesTask(
            String nombre,
            CentralSoldadura centralSoldadura,
            BlockingQueue<Integer> colaAverias,
            SupervisorCentral supervisor,
            long intervaloReintentoMinMs,
            long intervaloReintentoMaxMs,
            long enfriamientoTrasAveriaMinMs,
            long enfriamientoTrasAveriaMaxMs
    )
    {
        this.nombre = nombre;
        this.centralSoldadura = centralSoldadura;
        this.colaAverias = colaAverias;
        this.supervisor = supervisor;
        this.intervaloReintentoMinMs = intervaloReintentoMinMs;
        this.intervaloReintentoMaxMs = intervaloReintentoMaxMs;
        this.enfriamientoTrasAveriaMinMs = enfriamientoTrasAveriaMinMs;
        this.enfriamientoTrasAveriaMaxMs = enfriamientoTrasAveriaMaxMs;
    }

    @Override
    public void run() {
        try {
            // Petita espera inicial perquè la línia arrenqui abans de la primera revisió d'avaries.
            Thread.sleep(900);

            while (supervisor.isFabricaActiva() && !Thread.currentThread().isInterrupted()) {
                supervisor.comprobarSeguridad();
                if (!supervisor.isFabricaActiva()) {
                    break;
                }

                // Adquisició no bloquejant (tryAcquire). No bloqueja mai el fil dimoni ni provoca deadlock.
                int indiceAveriado = centralSoldadura.intentarAveriarEstacionLibre();
                if (indiceAveriado >= 0) {
                    try {
                        // Encolam l'índex dins la BlockingQueue segura entre fils perquè l'atengui el Tècnic.
                        colaAverias.put(indiceAveriado);
                        averiasProvocadas++;
                        estadoActual = "Averia disparada en Est.#" + (indiceAveriado + 1);
                    } catch (InterruptedException e) {
                        // Si l'interrompen abans d'encolar, desfeim l'avaria per no perdre el permís del semàfor.
                        centralSoldadura.cancelarAveria(indiceAveriado);
                        throw e;
                    }

                    long enfriamiento = ThreadLocalRandom.current()
                            .nextLong(enfriamientoTrasAveriaMinMs, enfriamientoTrasAveriaMaxMs + 1);
                    Thread.sleep(enfriamiento);
                } else {
                    estadoActual = "Vigilando (todas ocupadas/averiadas)";
                    long esperaReintento = ThreadLocalRandom.current()
                            .nextLong(intervaloReintentoMinMs, intervaloReintentoMaxMs + 1);
                    Thread.sleep(esperaReintento);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            estadoActual = "Detenido";
        }
    }

    public String getNombre() {
        return nombre;
    }

    public String getEstadoActual() {
        return estadoActual;
    }

    public int getAveriasProvocadas() {
        return averiasProvocadas;
    }
}
