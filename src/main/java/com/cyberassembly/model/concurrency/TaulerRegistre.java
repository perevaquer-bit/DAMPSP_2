package com.cyberassembly.model.concurrency;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Semaphore;

/**
 * Recurs passiu compartit que representa el Tauler de Registre Central de qualitat.
 *
 * Mecanisme 2 de sincronització:
 * Empram un Semaphore binari / Mutex (new Semaphore(1, true)) per garantir un accés
 * estrictament exclusiu a l'hora de signar certificats de qualitat, alliberant sempre el permís dins el finally.
 */
public class TaulerRegistre {

    private final Semaphore mutex = new Semaphore(1, true);
    private final long tiempoFirmaMs;

    private volatile int cochesCertificados = 0;
    private volatile String robotFirmando = "Libre";
    private volatile String ultimoCertificado = "Ninguno";
    private final List<String> historialCertificados = new ArrayList<>();

    public TaulerRegistre(long tiempoFirmaMs) {
        if (tiempoFirmaMs < 0) {
            throw new IllegalArgumentException("El tiempo de firma no puede ser negativo.");
        }
        this.tiempoFirmaMs = tiempoFirmaMs;
    }

    /**
     * Signa i registra de forma exclusiva el certificat de qualitat d'un vehicle acabat.
     *
     * @param nombreRobot    robot que sol·licita la certificació
     * @param idBateria      identificador de la bateria muntada
     * @param numeroEstacion número visible (1..N) de l'estació on s'ha soldat el vehicle
     * @return número correlatiu del certificat emès
     * @throws InterruptedException si interrompen el fil mentre espera o mentre signa
     */
    public int registrarCoche(String nombreRobot, String idBateria, int numeroEstacion) throws InterruptedException {
        // SECCIÓ CRÍTICA (Exclusió mútua). Semaphore binari (1, true) fent de Mutex just.
        // Evitam actualitzacions perdudes (lost updates) al comptador cochesCertificados i que es corrompi
        // l'historial compartit quan diversos robots volen signar alhora.
        mutex.acquire();
        try {
            robotFirmando = nombreRobot;
            if (tiempoFirmaMs > 0) {
                Thread.sleep(tiempoFirmaMs);
            }
            int numeroCertificado = cochesCertificados + 1;
            cochesCertificados = numeroCertificado;

            String certificado = String.format("CERT-%03d (%s | %s | Est.%d)",
                    numeroCertificado, nombreRobot, idBateria, numeroEstacion);
            historialCertificados.add(certificado);
            ultimoCertificado = certificado;
            return numeroCertificado;
        } finally {
            // Alliberament assegurat dins el finally. Evitam que el tauler quedi bloquejat per sempre
            // si salta una InterruptedException o qualque altra excepció en temps d'execució.
            robotFirmando = "Libre";
            mutex.release();
        }
    }

    public int getCochesCertificados() {
        return cochesCertificados;
    }

    public String getRobotFirmando() {
        return robotFirmando;
    }

    public String getUltimoCertificado() {
        return ultimoCertificado;
    }

    public int getTamanoHistorial() throws InterruptedException {
        mutex.acquire();
        try {
            return historialCertificados.size();
        } finally {
            mutex.release();
        }
    }
}
