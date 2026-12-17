package com.cyberassembly.tasks;

import com.cyberassembly.model.concurrency.CintaTransportadora;
import com.cyberassembly.model.concurrency.SupervisorCentral;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Tasca productora (AGV) que transporta bateries i les posa damunt la CintaTransportadora.
 * Implementa Runnable, rep els monitors pel constructor i mai escriu directament per consola.
 */
public class AGVTask implements Runnable {

    private final String nombre;
    private final String codigoCorto;
    private final CintaTransportadora cinta;
    private final SupervisorCentral supervisor;
    private final long tiempoTransporteMinMs;
    private final long tiempoTransporteMaxMs;

    private volatile String estadoActual = "Iniciando";
    private volatile int bateriasEntregadas = 0;

    public AGVTask(
            String nombre,
            String codigoCorto,
            CintaTransportadora cinta,
            SupervisorCentral supervisor,
            long tiempoTransporteMinMs,
            long tiempoTransporteMaxMs
    )
    {
        this.nombre = nombre;
        this.codigoCorto = codigoCorto;
        this.cinta = cinta;
        this.supervisor = supervisor;
        this.tiempoTransporteMinMs = tiempoTransporteMinMs;
        this.tiempoTransporteMaxMs = tiempoTransporteMaxMs;
    }

    @Override
    public void run() {
        int secuencia = 1;
        try {
            while (supervisor.isFabricaActiva() && !Thread.currentThread().isInterrupted()) {
                // Control d'emergència (Monitor synchronized + wait). Atura l'AGV si hi ha sobrescalfament.
                estadoActual = "Verificando seguridad";
                supervisor.comprobarSeguridad();
                if (!supervisor.isFabricaActiva()) {
                    break;
                }

                estadoActual = "Transportando bateria";
                long tiempoTransporte = ThreadLocalRandom.current()
                        .nextLong(tiempoTransporteMinMs, tiempoTransporteMaxMs + 1);
                Thread.sleep(tiempoTransporte);

                supervisor.comprobarSeguridad();
                if (!supervisor.isFabricaActiva()) {
                    break;
                }

                String idBateria = String.format("BAT-%s-%03d", codigoCorto, secuencia++);
                estadoActual = "Esperando hueco en cinta (" + idBateria + ")";

                // Inserció bloquejant controlada per ReentrantLock + Condition(cintaNoPlena).
                cinta.depositarBateria(idBateria);
                bateriasEntregadas++;
                estadoActual = "Entregada " + idBateria;
            }
        } catch (InterruptedException e) {
            // Bona pràctica de concurrència. Restauram sempre l'estat d'interrupció del fil.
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

    public int getBateriasEntregadas() {
        return bateriasEntregadas;
    }
}
