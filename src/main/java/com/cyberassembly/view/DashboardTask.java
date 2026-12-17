package com.cyberassembly.view;

import com.cyberassembly.model.concurrency.CentralSoldadura;
import com.cyberassembly.model.concurrency.CentralSoldadura.SnapshotEstacion;
import com.cyberassembly.model.concurrency.CintaTransportadora;
import com.cyberassembly.model.concurrency.CintaTransportadora.SnapshotCinta;
import com.cyberassembly.model.concurrency.SupervisorCentral;
import com.cyberassembly.model.concurrency.TaulerRegistre;
import com.cyberassembly.tasks.AGVTask;
import com.cyberassembly.tasks.RobotTask;
import com.cyberassembly.tasks.SensorAvariesTask;
import com.cyberassembly.tasks.TecnicMantenimentTask;
import java.util.List;
import java.util.concurrent.BlockingQueue;

/**
 * Vista de monitorització periòdica per consola amb refresc cada 1000 ms.
 * Centralitza tota la sortida en temps real perquè cap fil del paquet tasks hagi de cridar System.out.println.
 */
public class DashboardTask implements Runnable {

    private static final String SEPARADOR_DOBLE = "================================================================================";
    private static final String SEPARADOR_SIMPLE = "--------------------------------------------------------------------------------";

    private final SupervisorCentral supervisor;
    private final CintaTransportadora cinta;
    private final CentralSoldadura centralSoldadura;
    private final TaulerRegistre taulerRegistre;
    private final BlockingQueue<Integer> colaAverias;
    private final List<RobotTask> robots;
    private final List<AGVTask> agvs;
    private final TecnicMantenimentTask tecnico;
    private final SensorAvariesTask sensor;
    private final int objetivoTotalCoches;
    private final long intervaloRefrescoMs;

    private int numeroCiclo = 0;

    public DashboardTask(SupervisorCentral supervisor,
                         CintaTransportadora cinta,
                         CentralSoldadura centralSoldadura,
                         TaulerRegistre taulerRegistre,
                         BlockingQueue<Integer> colaAverias,
                         List<RobotTask> robots,
                         List<AGVTask> agvs,
                         TecnicMantenimentTask tecnico,
                         SensorAvariesTask sensor,
                         int objetivoTotalCoches,
                         long intervaloRefrescoMs) {
        this.supervisor = supervisor;
        this.cinta = cinta;
        this.centralSoldadura = centralSoldadura;
        this.taulerRegistre = taulerRegistre;
        this.colaAverias = colaAverias;
        this.robots = robots;
        this.agvs = agvs;
        this.tecnico = tecnico;
        this.sensor = sensor;
        this.objetivoTotalCoches = objetivoTotalCoches;
        this.intervaloRefrescoMs = intervaloRefrescoMs;
    }

    @Override
    public void run() {
        long inicioMs = System.currentTimeMillis();
        try {
            while (supervisor.isFabricaActiva() && !Thread.currentThread().isInterrupted()) {
                imprimirFotograma(inicioMs);
                Thread.sleep(intervaloRefrescoMs);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Monta tot el panell dins un únic buffer i l'imprimeix de cop per evitar línies mesclades per consola.
     */
    private void imprimirFotograma(long inicioMs) {
        numeroCiclo++;
        double segundos = (System.currentTimeMillis() - inicioMs) / 1000.0;
        boolean alerta = supervisor.isAlertaActiva();
        int pausados = supervisor.getNumeroHilosPausados();
        SnapshotCinta snapCinta = cinta.obtenerSnapshot();
        SnapshotEstacion[] estaciones = centralSoldadura.obtenerSnapshot();
        int certificados = taulerRegistre.getCochesCertificados();

        StringBuilder sb = new StringBuilder(1024);
        sb.append('\n').append(SEPARADOR_DOBLE).append('\n');
        sb.append(String.format("  CYBERASSEMBLY MONITOR | Tick #%02d | Tiempo: %5.1fs | Seguridad: %s%n",
                numeroCiclo,
                segundos,
                alerta
                        ? "[!! ALERTA SOBRECALENTAMIENTO !!] (Pausados: " + pausados + ")"
                        : "[OK - OPERATIVA]"));
        sb.append(SEPARADOR_DOBLE).append('\n');

        // 1. Cinta transportadora (ReentrantLock + Condition)
        sb.append(String.format("  [CINTA BATERIAS]  Ocupacion: %d / %d %s | Producidas: %d | Consumidas: %d%n",
                snapCinta.ocupacion(),
                snapCinta.capacidad(),
                construirBarra(snapCinta.ocupacion(), snapCinta.capacidad(), 10),
                snapCinta.totalDepositadas(),
                snapCinta.totalExtraidas()));

        // 2. Tauler de registre (Semaphore binari / Mutex)
        sb.append(String.format("  [TABLERO CALIDAD] Certificados: %d / %d %s | Firmando: %-10s | Ultimo: %s%n",
                certificados,
                objetivoTotalCoches,
                construirBarra(certificados, objetivoTotalCoches, 12),
                taulerRegistre.getRobotFirmando(),
                taulerRegistre.getUltimoCertificado()));

        sb.append(SEPARADOR_SIMPLE).append('\n');

        // 3. Estacions de soldadura (Semaphore comptador + synchronized ràpid)
        sb.append(String.format("  [ESTACIONES SOLDADURA] (Permisos disponibles: %d / %d)%n",
                centralSoldadura.getPermisosDisponibles(),
                centralSoldadura.getNumEstaciones()));
        for (SnapshotEstacion est : estaciones) {
            String detalle = switch (est.estado()) {
                case LIBRE -> "[LIBRE]    ---";
                case OCUPADA -> "[OCUPADA]  por " + est.ocupante();
                case AVERIADA -> "[AVERIADA] permiso retenido (esperando reparacion)";
            };
            sb.append(String.format("    - Estacion #%d : %s%n", est.numero(), detalle));
        }

        sb.append(SEPARADOR_SIMPLE).append('\n');

        // 4. Opció Extra B: Manteniment i Sensor Dimoni
        String estadoTecnico = supervisor.estaHiloPausado(tecnico.getNombre())
                ? "[PAUSADO - ALERTA] " + tecnico.getEstadoActual()
                : tecnico.getEstadoActual();
        String estadoSensor = supervisor.estaHiloPausado(sensor.getNombre())
                ? "[PAUSADO - ALERTA]"
                : sensor.getEstadoActual();
        sb.append(String.format("  [MANTENIMIENTO]   Tecnico: %-36s | Reparadas: %d | En cola: %d%n",
                estadoTecnico,
                tecnico.getReparacionesCompletadas(),
                colaAverias.size()));
        sb.append(String.format("  [SENSOR DEMONIO]  Sensor : %-36s | Averias provocadas: %d%n",
                estadoSensor,
                sensor.getAveriasProvocadas()));

        sb.append(SEPARADOR_SIMPLE).append('\n');

        // 5. AGVs subministradors
        sb.append("  [AGVs PRODUCTORES]\n");
        for (AGVTask agv : agvs) {
            String estadoAgv = supervisor.estaHiloPausado(agv.getNombre())
                    ? "[PAUSADO - ALERTA]"
                    : agv.getEstadoActual();
            sb.append(String.format("    - %-10s | Entregadas: %2d | Estado: %s%n",
                    agv.getNombre(),
                    agv.getBateriasEntregadas(),
                    estadoAgv));
        }

        // 6. Robots assembladors
        sb.append("  [ROBOTS ENSAMBLADORES]\n");
        for (RobotTask robot : robots) {
            String estadoRobot = supervisor.estaHiloPausado(robot.getNombre())
                    ? "[PAUSADO - ALERTA]"
                    : robot.getEstadoActual();
            sb.append(String.format("    - %-10s | Progreso: %2d/%-2d | Estado: %s%n",
                    robot.getNombre(),
                    robot.getCochesCompletados(),
                    robot.getCochesObjetivo(),
                    estadoRobot));
        }

        sb.append(SEPARADOR_DOBLE).append('\n');
        System.out.print(sb);
    }

    private String construirBarra(int actual, int maximo, int ancho) {
        if (maximo <= 0) {
            return "[" + "-".repeat(ancho) + "]";
        }
        int llenos = (int) Math.round((Math.min(actual, maximo) / (double) maximo) * ancho);
        return "[" + "#".repeat(Math.max(0, llenos)) + "-".repeat(Math.max(0, ancho - llenos)) + "]";
    }
}
