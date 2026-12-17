package com.cyberassembly.app;

import com.cyberassembly.model.concurrency.CentralSoldadura;
import com.cyberassembly.model.concurrency.CintaTransportadora;
import com.cyberassembly.model.concurrency.CintaTransportadora.SnapshotCinta;
import com.cyberassembly.model.concurrency.SupervisorCentral;
import com.cyberassembly.model.concurrency.TaulerRegistre;
import com.cyberassembly.tasks.AGVTask;
import com.cyberassembly.tasks.RobotTask;
import com.cyberassembly.tasks.SensorAvariesTask;
import com.cyberassembly.tasks.TecnicMantenimentTask;
import com.cyberassembly.view.DashboardTask;
import java.util.ArrayList;
import java.util.List;
import java.util.Scanner;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * Punt d'entrada i orquestrador principal de la simulació CyberAssembly.
 *
 * Responsabilitats principals:
 * - Llegir els paràmetres inicials per consola, deixant valors per defecte en prémer Enter.
 * - Instanciar els 4 recursos passius de sincronització i la cua d'avaries de l'Opció B.
 * - Crear i posar en marxa tots els fils amb start() (mai run()) i configurar SensorAvariesTask amb setDaemon(true).
 * - Simular l'alerta de sobrescalfament (s'activa als 3 segons i es resol al cap de 2,5 segons).
 * - Coordinar el tancament ordenat esperant amb join() tots els robots i tots els fils no-dimoni.
 * - Validar al final que el recompte de vehicles certificats quadra exactament amb l'objectiu.
 */
public class MainApp {

    private static final int DEF_NUM_ROBOTS = 4;
    private static final int DEF_COCHES_POR_ROBOT = 4;
    private static final int DEF_NUM_ESTACIONES = 3;
    private static final int DEF_CAPACIDAD_CINTA = 5;
    private static final int DEF_NUM_AGVS = 2;

    private static final long RETARDO_ALERTA_MS = 3000L;
    private static final long DURACION_ALERTA_MS = 2500L;
    private static final long INTERVALO_DASHBOARD_MS = 1000L;
    private static final long TIEMPO_FIRMA_MS = 160L;

    public static void main(String[] args) {
        Scanner scanner = new Scanner(System.in);

        System.out.println("================================================================================");
        System.out.println("             CYBERASSEMBLY - LINEA DE MONTAJE DE VEHICULOS ELECTRICOS           ");
        System.out.println("================================================================================");
        System.out.println("Configuracion inicial (pulsa Enter en cualquier parametro para usar el valor por defecto):");

        int numRobots = leerParametroEntero(scanner, "Numero de robots ensambladores", DEF_NUM_ROBOTS);
        int cochesPorRobot = leerParametroEntero(scanner, "Coches a fabricar por robot", DEF_COCHES_POR_ROBOT);
        int numEstaciones = leerParametroEntero(scanner, "Numero de estaciones de soldadura", DEF_NUM_ESTACIONES);
        int capacidadCinta = leerParametroEntero(scanner, "Capacidad maxima de la cinta de baterias", DEF_CAPACIDAD_CINTA);
        int numAgvs = leerParametroEntero(scanner, "Numero de AGVs productores", DEF_NUM_AGVS);

        int objetivoTotalCoches = numRobots * cochesPorRobot;
        System.out.printf("%n[INICIO] Robots: %d | Coches/Robot: %d (Objetivo: %d) | Estaciones: %d | Cinta: %d | AGVs: %d%n",
                numRobots, cochesPorRobot, objetivoTotalCoches, numEstaciones, capacidadCinta, numAgvs);

        // 1. Instanciació dels 4 monitors passius compartits i de la cua d'avaries (Opció B)
        SupervisorCentral supervisor = new SupervisorCentral();
        CintaTransportadora cinta = new CintaTransportadora(capacidadCinta);
        CentralSoldadura centralSoldadura = new CentralSoldadura(numEstaciones);
        TaulerRegistre taulerRegistre = new TaulerRegistre(TIEMPO_FIRMA_MS);
        BlockingQueue<Integer> colaAverias = new LinkedBlockingQueue<>();

        // 2. Creació de les tasques Runnable i dels fils corresponents
        List<AGVTask> agvTasks = new ArrayList<>();
        List<Thread> hilosAgv = new ArrayList<>();
        for (int i = 1; i <= numAgvs; i++) {
            String nombreAgv = "AGV-" + i;
            AGVTask agvTask = new AGVTask(nombreAgv, "A" + i, cinta, supervisor, 380L, 680L);
            agvTasks.add(agvTask);
            hilosAgv.add(new Thread(agvTask, nombreAgv));
        }

        List<RobotTask> robotTasks = new ArrayList<>();
        List<Thread> hilosRobot = new ArrayList<>();
        for (int i = 1; i <= numRobots; i++) {
            String nombreRobot = "Robot-" + i;
            RobotTask robotTask = new RobotTask(
                    nombreRobot,
                    cochesPorRobot,
                    cinta,
                    centralSoldadura,
                    taulerRegistre,
                    supervisor,
                    500L,
                    800L
            );
            robotTasks.add(robotTask);
            hilosRobot.add(new Thread(robotTask, nombreRobot));
        }

        // Opció B: configuram EXPLÍCITAMENT el Sensor d'avaries com a Fil Dimoni abans de cridar start()
        SensorAvariesTask sensorTask = new SensorAvariesTask(
                "Sensor-Averias",
                centralSoldadura,
                colaAverias,
                supervisor,
                400L,
                650L,
                2100L,
                2900L
        );
        Thread hiloSensor = new Thread(sensorTask, sensorTask.getNombre());
        hiloSensor.setDaemon(true);

        // Opció B: Tècnic de manteniment (fil no-dimoni integrat amb SupervisorCentral)
        TecnicMantenimentTask tecnicoTask = new TecnicMantenimentTask(
                "Tecnico-Mant",
                centralSoldadura,
                colaAverias,
                supervisor,
                1100L,
                1500L
        );
        Thread hiloTecnico = new Thread(tecnicoTask, tecnicoTask.getNombre());

        // Vista periòdica per consola cada 1000 ms
        DashboardTask dashboardTask = new DashboardTask(
                supervisor,
                cinta,
                centralSoldadura,
                taulerRegistre,
                colaAverias,
                robotTasks,
                agvTasks,
                tecnicoTask,
                sensorTask,
                objetivoTotalCoches,
                INTERVALO_DASHBOARD_MS
        );
        Thread hiloDashboard = new Thread(dashboardTask, "Dashboard");

        long inicioSimulacionMs = System.currentTimeMillis();

        // 3. Arrencada de TOTS els fils obligatòriament amb .start() (mai .run())
        hiloDashboard.start();
        for (Thread hiloAgv : hilosAgv) {
            hiloAgv.start();
        }
        hiloTecnico.start();
        hiloSensor.start();
        for (Thread hiloRobot : hilosRobot) {
            hiloRobot.start();
        }

        try {
            // 4. Simulació de l'aturada d'emergència. Activació als 3 s i resolució al cap de 2,5 s
            Thread.sleep(RETARDO_ALERTA_MS);
            supervisor.activarAlertaSobrecalentamiento();
            try {
                Thread.sleep(DURACION_ALERTA_MS);
            } finally {
                // Asseguram el despertar (notifyAll) fins i tot si el fil principal rebés una interrupció
                supervisor.desactivarAlertaSobrecalentamiento();
            }

            // 5. Esperam amb .join() fins que TOTS els robots completin exactament la seva quota
            for (Thread hiloRobot : hilosRobot) {
                hiloRobot.join();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            for (Thread hiloRobot : hilosRobot) {
                hiloRobot.interrupt();
            }
            System.err.println("[AVISO] El hilo principal fue interrumpido durante la simulacion.");
        } finally {
            // 6. Tancament coordinat. Avisam de l'aturada global i despertam qualque fil que quedi dins wait()
            supervisor.detenerFabrica();

            // Interrompem els fils auxiliars que puguin estar bloquejats en esperes (await / take / sleep)
            for (Thread hiloAgv : hilosAgv) {
                hiloAgv.interrupt();
            }
            hiloTecnico.interrupt();
            hiloDashboard.interrupt();

            // Esperam obligatòriament tots els fils no-dimoni amb .join()
            esperarHiloNoDemonio(hilosRobot);
            esperarHiloNoDemonio(hilosAgv);
            esperarHiloNoDemonio(List.of(hiloTecnico, hiloDashboard));
        }

        // Buidam qualque avaria que hagi quedat pendent dins la cua en aturar el tècnic per comprovar els permisos
        Integer indicePendiente;
        while ((indicePendiente = colaAverias.poll()) != null) {
            centralSoldadura.cancelarAveria(indicePendiente);
        }

        long duracionTotalMs = System.currentTimeMillis() - inicioSimulacionMs;
        imprimirResumenFinal(
                objetivoTotalCoches,
                taulerRegistre,
                cinta,
                centralSoldadura,
                supervisor,
                robotTasks,
                agvTasks,
                sensorTask,
                tecnicoTask,
                duracionTotalMs
        );
    }

    private static int leerParametroEntero(Scanner scanner, String descripcion, int valorPorDefecto) {
        while (true) {
            System.out.printf("  > %s [%d]: ", descripcion, valorPorDefecto);
            if (!scanner.hasNextLine()) {
                System.out.println(valorPorDefecto + " (por defecto)");
                return valorPorDefecto;
            }
            String entrada = scanner.nextLine().replace("\uFEFF", "").trim();
            if (entrada.isEmpty()) {
                return valorPorDefecto;
            }
            try {
                int valor = Integer.parseInt(entrada);
                if (valor > 0) {
                    return valor;
                }
                System.out.println("    Valor invalido: introduce un numero entero positivo.");
            } catch (NumberFormatException e) {
                System.out.println("    Formato invalido: introduce un numero entero o pulsa Enter.");
            }
        }
    }

    private static void esperarHiloNoDemonio(List<Thread> hilos) {
        for (Thread hilo : hilos) {
            try {
                hilo.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void imprimirResumenFinal(
            int objetivoTotalCoches,
            TaulerRegistre taulerRegistre,
            CintaTransportadora cinta,
            CentralSoldadura centralSoldadura,
            SupervisorCentral supervisor,
            List<RobotTask> robotTasks,
            List<AGVTask> agvTasks,
            SensorAvariesTask sensorTask,
            TecnicMantenimentTask tecnicoTask,
            long duracionTotalMs
            )
    {
        int certificados = taulerRegistre.getCochesCertificados();
        boolean conteoExacto = (certificados == objetivoTotalCoches);
        int permisosFinales = centralSoldadura.getPermisosDisponibles();
        boolean permisosIntegros = (permisosFinales == centralSoldadura.getNumEstaciones());
        SnapshotCinta snapCinta = cinta.obtenerSnapshot();

        System.out.println();
        System.out.println("================================================================================");
        System.out.println("                    RESUMEN FINAL DE PRODUCCION - CYBERASSEMBLY                 ");
        System.out.println("================================================================================");
        System.out.printf("  Duracion total simulacion     : %.2f segundos%n", duracionTotalMs / 1000.0);
        System.out.printf("  Objetivo total de vehiculos   : %d%n", objetivoTotalCoches);
        System.out.printf("  Vehiculos certificados (Mutex): %d%n", certificados);
        System.out.printf("  Verificacion conteo exacto    : %s%n",
                conteoExacto ? "[OK] EXACTO (" + certificados + " == " + objetivoTotalCoches + ")"
                        : "[ERROR] DESCUADRE (" + certificados + " != " + objetivoTotalCoches + ")");
        System.out.println("--------------------------------------------------------------------------------");
        System.out.printf("  Cinta baterias (Lock/Cond)    : Producidas=%d | Consumidas=%d | Remanente=%d/%d%n",
                snapCinta.totalDepositadas(), snapCinta.totalExtraidas(),
                snapCinta.ocupacion(), snapCinta.capacidad());
        System.out.printf("  Soldadura (Semaphore+Sync)    : Soldaduras=%d | Permisos finales=%d/%d (%s)%n",
                centralSoldadura.getTotalSoldadurasCompletadas(),
                permisosFinales,
                centralSoldadura.getNumEstaciones(),
                permisosIntegros ? "INTEGROS" : "REVISAR");
        System.out.printf("  Alertas emergencia (Monitor)  : Activadas=%d | Estado final=%s%n",
                supervisor.getTotalAlertasActivadas(),
                supervisor.isFabricaActiva() ? "ACTIVA" : "DETENIDA LIMPIAMENTE");
        System.out.printf("  Mantenimiento (Opcion B)      : Averias sensor=%d | Reparadas tecnico=%d | Canceladas cierre=%d%n",
                sensorTask.getAveriasProvocadas(),
                tecnicoTask.getReparacionesCompletadas(),
                centralSoldadura.getTotalAveriasCanceladas());
        System.out.println("--------------------------------------------------------------------------------");
        System.out.println("  Detalle por Robot:");
        for (RobotTask robot : robotTasks) {
            System.out.printf("    - %-10s : %d / %d (%s)%n",
                    robot.getNombre(),
                    robot.getCochesCompletados(),
                    robot.getCochesObjetivo(),
                    robot.getEstadoActual());
        }
        System.out.println("  Detalle por AGV:");
        for (AGVTask agv : agvTasks) {
            System.out.printf("    - %-10s : %d baterias entregadas%n",
                    agv.getNombre(),
                    agv.getBateriasEntregadas());
        }
        System.out.println("================================================================================");
    }
}
