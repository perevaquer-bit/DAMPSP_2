package com.cyberassembly.tasks;

import com.cyberassembly.model.concurrency.CentralSoldadura;
import com.cyberassembly.model.concurrency.CintaTransportadora;
import com.cyberassembly.model.concurrency.SupervisorCentral;
import com.cyberassembly.model.concurrency.TaulerRegistre;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Tasca consumidora i assembladora (Robot) que fabrica la seva quota exacta de vehicles elèctrics.
 * Integra els 4 mecanismes de sincronització dins un flux lliure de deadlocks:
 * 1. Comprovació d'emergència (SupervisorCentral) sempre fora dels bloqueigs d'altres recursos.
 * 2. Extracció d'una bateria de la CintaTransportadora.
 * 3. Soldadura a una estació assignada de CentralSoldadura amb alliberament assegurat dins el finally.
 * 4. Certificació exclusiva al TaulerRegistre.
 */
public class RobotTask implements Runnable {

    private final String nombre;
    private final int cochesObjetivo;
    private final CintaTransportadora cinta;
    private final CentralSoldadura centralSoldadura;
    private final TaulerRegistre taulerRegistre;
    private final SupervisorCentral supervisor;
    private final long tiempoSoldaduraMinMs;
    private final long tiempoSoldaduraMaxMs;

    private volatile String estadoActual = "Iniciando";
    private volatile int cochesCompletados = 0;

    public RobotTask(
            String nombre,
            int cochesObjetivo,
            CintaTransportadora cinta,
            CentralSoldadura centralSoldadura,
            TaulerRegistre taulerRegistre,
            SupervisorCentral supervisor,
            long tiempoSoldaduraMinMs,
            long tiempoSoldaduraMaxMs
    )
    {
        this.nombre = nombre;
        this.cochesObjetivo = cochesObjetivo;
        this.cinta = cinta;
        this.centralSoldadura = centralSoldadura;
        this.taulerRegistre = taulerRegistre;
        this.supervisor = supervisor;
        this.tiempoSoldaduraMinMs = tiempoSoldaduraMinMs;
        this.tiempoSoldaduraMaxMs = tiempoSoldaduraMaxMs;
    }

    @Override
    public void run() {
        try {
            for (int coche = 1; coche <= cochesObjetivo; coche++) {
                // Control d'emergència abans d'agafar recursos. Evitam retenir permisos mentre estam dins es wait().
                supervisor.comprobarSeguridad();
                if (!supervisor.isFabricaActiva()) {
                    break;
                }

                // FASE 1: Treure una bateria de la cinta (ReentrantLock + Condition cintaNoBuida).
                estadoActual = "Esperando bateria (Coche " + coche + "/" + cochesObjetivo + ")";
                String idBateria = cinta.extraerBateria();

                supervisor.comprobarSeguridad();
                if (!supervisor.isFabricaActiva()) {
                    break;
                }

                // FASE 2: Ocupar una estació de soldadura (Semaphore comptador + synchronized ràpid).
                estadoActual = "Esperando estacion libre (" + idBateria + ")";
                int indiceEstacion = centralSoldadura.ocuparEstacion(nombre);
                try {
                    estadoActual = "Soldando Est.#" + (indiceEstacion + 1) + " (" + idBateria + ")";
                    long tiempoSoldadura = ThreadLocalRandom.current()
                            .nextLong(tiempoSoldaduraMinMs, tiempoSoldaduraMaxMs + 1);
                    Thread.sleep(tiempoSoldadura);
                } finally {
                    // Asseguram que el permís de l'estació s'allibera fins i tot si salta alguna interrupció inesperada.
                    centralSoldadura.liberarEstacion(indiceEstacion);
                }

                supervisor.comprobarSeguridad();
                if (!supervisor.isFabricaActiva()) {
                    break;
                }

                // FASE 3: Signar el certificat de qualitat (Semaphore binari / Mutex).
                estadoActual = "En tablero de registro (" + idBateria + ")";
                int numeroCertificado = taulerRegistre.registrarCoche(nombre, idBateria, indiceEstacion + 1);
                cochesCompletados++;
                estadoActual = "Certificado #" + numeroCertificado + " (" + cochesCompletados + "/" + cochesObjetivo + ")";
            }

            if (cochesCompletados == cochesObjetivo) {
                estadoActual = "CUOTA COMPLETADA (" + cochesCompletados + "/" + cochesObjetivo + ")";
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            estadoActual = "Interrumpido (" + cochesCompletados + "/" + cochesObjetivo + ")";
        }
    }

    public String getNombre() {
        return nombre;
    }

    public int getCochesObjetivo() {
        return cochesObjetivo;
    }

    public int getCochesCompletados() {
        return cochesCompletados;
    }

    public String getEstadoActual() {
        return estadoActual;
    }
}
