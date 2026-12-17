package com.cyberassembly.model.concurrency;

import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Recurs passiu compartit que implementa el Protocol d'Aturada d'Emergència per Sobrescalfament.
 *
 * Mecanisme 4 de sincronització:
 * Monitor intrínsec de Java (synchronized + wait() / notifyAll()).
 */
public class SupervisorCentral {

    private boolean alertaSobrecalentamiento = false;
    private boolean fabricaActiva = true;
    private int totalAlertasActivadas = 0;
    private final Set<String> hilosPausados = new LinkedHashSet<>();

    /**
     * Punt de control de seguretat que criden els fils treballadors abans de continuar la seva feina.
     * Si hi ha una alerta activa, el fil deixa anar el monitor i queda suspès fins que es resolgui o es tanqui la fàbrica.
     *
     * @throws InterruptedException si interrompen el fil mentre està en espera
     */
    public synchronized void comprobarSeguridad() throws InterruptedException {
        String nombreHilo = Thread.currentThread().getName();
        // SECCIÓ CRÍTICA (Monitor natiu). Synchronized + wait() dins un bucle while.
        // Evitam l'espera activa (busy-waiting) i ens protegim contra despertars espuris (spurious wakeups),
        // assegurant que cap fil reprengui la producció mentre duri el sobrescalfament.
        while (alertaSobrecalentamiento && fabricaActiva) {
            hilosPausados.add(nombreHilo);
            try {
                wait();
            } finally {
                hilosPausados.remove(nombreHilo);
            }
        }
    }

    /**
     * Activa l'alerta global de sobrescalfament per pausar de manera cooperativa els fils treballadors.
     */
    public synchronized void activarAlertaSobrecalentamiento() {
        if (fabricaActiva && !alertaSobrecalentamiento) {
            alertaSobrecalentamiento = true;
            totalAlertasActivadas++;
        }
    }

    /**
     * Resol l'alerta de sobrescalfament i desperta de cop tots els fils que estaven pausats.
     */
    public synchronized void desactivarAlertaSobrecalentamiento() {
        if (alertaSobrecalentamiento) {
            alertaSobrecalentamiento = false;
            // SECCIÓ CRÍTICA (Notificació massiva). notifyAll() damunt el monitor intrínsec.
            // Evitam pèrdues de senyals (lost wakeup) i bloqueigs permanents despertant tots els fils
            // a l'espera (robots, AGVs, tècnic i sensor), i no només un d'arbitrari com faria notify().
            notifyAll();
        }
    }

    /**
     * Avisa del tancament ordenat de la fàbrica i allibera qualsevol fil que encara quedi retingut dins wait().
     */
    public synchronized void detenerFabrica() {
        fabricaActiva = false;
        alertaSobrecalentamiento = false;
        // Despertam qualque fil que pogués seguir suspès perquè pugui acabar de manera neta.
        notifyAll();
    }

    public synchronized boolean isAlertaActiva() {
        return alertaSobrecalentamiento;
    }

    public synchronized boolean isFabricaActiva() {
        return fabricaActiva;
    }

    public synchronized boolean estaHiloPausado(String nombreHilo) {
        return hilosPausados.contains(nombreHilo);
    }

    public synchronized int getNumeroHilosPausados() {
        return hilosPausados.size();
    }

    public synchronized int getTotalAlertasActivadas() {
        return totalAlertasActivadas;
    }
}
