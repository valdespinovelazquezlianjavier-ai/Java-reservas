
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

class ReservasApp {

    
    public enum EstadoAsiento {
        DISPONIBLE,
        BLOQUEADO,
        RESERVADO
    }

    public static class Asiento {
        private final String codigo;
        private EstadoAsiento estado;
        private String propietarioId;
        private Instant expiracionBloqueo;

        public Asiento(String codigo) {
            this.codigo = Objects.requireNonNull(codigo);
            this.estado = EstadoAsiento.DISPONIBLE;
        }

        private Asiento(Asiento otro) {
            this.codigo = otro.codigo;
            this.estado = otro.estado;
            this.propietarioId = otro.propietarioId;
            this.expiracionBloqueo = otro.expiracionBloqueo;
        }

        public Asiento copiar() {
            return new Asiento(this);
        }

        public void restaurarDesde(Asiento snapshot) {
            this.estado = snapshot.estado;
            this.propietarioId = snapshot.propietarioId;
            this.expiracionBloqueo = snapshot.expiracionBloqueo;
        }

        public String getCodigo() { return codigo; }
        public EstadoAsiento getEstado() { return estado; }
        public String getPropietarioId() { return propietarioId; }
        public Instant getExpiracionBloqueo() { return expiracionBloqueo; }
    }

    public static class Evento {
        private final String id;
        private final int capacidadTotal;
        private final Map<String, Asiento> asientos;
        private final Map<String, List<String>> tokensProcesados;

        public Evento(String id, int capacidadTotal) {
            if (capacidadTotal <= 0) {
                throw new IllegalArgumentException("La capacidad debe ser mayor a 0");
            }
            this.id = Objects.requireNonNull(id);
            this.capacidadTotal = capacidadTotal;
            this.asientos = new LinkedHashMap<>();
            this.tokensProcesados = new HashMap<>();

            for (int i = 1; i <= capacidadTotal; i++) {
                String codigo = "A" + i;
                this.asientos.put(codigo, new Asiento(codigo));
            }
        }

        public String getId() { return id; }
        public int getCapacidadTotal() { return capacidadTotal; }
        public Map<String, Asiento> getAsientos() { return asientos; }
        public Map<String, List<String>> getTokensProcesados() { return tokensProcesados; }
    }
    @FunctionalInterface
    public interface AuditoriaHook {
        void registrar(String eventoId, String usuarioId, List<String> codigos, String tokenIdempotencia);
    }

    public static class RelojSimulado extends Clock {
        private Instant instanteActual;
        private final ZoneId zona;

        public RelojSimulado(Instant inicio) {
            this.instanteActual = Objects.requireNonNull(inicio);
            this.zona = ZoneId.of("UTC");
        }

        public synchronized void avanzarSegundos(long segundos) {
            if (segundos < 0) {
                throw new IllegalArgumentException("No se puede retroceder el tiempo en este reloj");
            }
            this.instanteActual = this.instanteActual.plusSeconds(segundos);
        }

        @Override
        public ZoneId getZone() {
            return zona;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public synchronized Instant instant() {
            return instanteActual;
        }
    }


    public static class ReservaService {
        private final Map<String, Evento> eventos = new ConcurrentHashMap<>();
        private final Clock clock;
        private volatile AuditoriaHook auditoriaHook;

        public ReservaService(Clock clock) {
            this.clock = Objects.requireNonNull(clock);
            this.auditoriaHook = (ev, usr, cods, tok) -> {}; // No-op por defecto
        }

        public void registrarEvento(Evento evento) {
            eventos.put(evento.getId(), evento);
        }

        public void setAuditoria(AuditoriaHook hook) {
            this.auditoriaHook = (hook != null) ? hook : (ev, usr, cods, tok) -> {};
        }

        private Evento obtenerEvento(String eventoId) {
            Evento evento = eventos.get(eventoId);
            if (evento == null) {
                throw new IllegalArgumentException("Evento no encontrado: " + eventoId);
            }
            return evento;
        }

        public void expirarBloqueos(String eventoId) {
            Evento evento = obtenerEvento(eventoId);
            synchronized (evento) {
                expirarBloqueosInterno(evento);
            }
        }

        private void expirarBloqueosInterno(Evento evento) {
            Instant ahora = clock.instant();
            for (Asiento asiento : evento.getAsientos().values()) {
                if (asiento.getEstado() == EstadoAsiento.BLOQUEADO
                        && asiento.getExpiracionBloqueo() != null
                        && !ahora.isBefore(asiento.getExpiracionBloqueo())) {
                    asiento.estado = EstadoAsiento.DISPONIBLE;
                    asiento.propietarioId = null;
                    asiento.expiracionBloqueo = null;
                }
            }
        }

        public boolean bloquearAsiento(String eventoId, String codigoAsiento, String usuarioId, long ttlSegundos) {
            if (ttlSegundos <= 0) {
                throw new IllegalArgumentException("TTL debe ser positivo");
            }
            Evento evento = obtenerEvento(eventoId);
            synchronized (evento) {
                expirarBloqueosInterno(evento);
                Asiento asiento = evento.getAsientos().get(codigoAsiento);
                if (asiento == null) {
                    throw new IllegalArgumentException("Asiento inexistente: " + codigoAsiento);
                }

                if (asiento.getEstado() == EstadoAsiento.DISPONIBLE) {
                    asiento.estado = EstadoAsiento.BLOQUEADO;
                    asiento.propietarioId = usuarioId;
                    asiento.expiracionBloqueo = clock.instant().plusSeconds(ttlSegundos);
                    return true;
                }
                return false;
            }
        }

        public List<String> confirmarReserva(String eventoId, List<String> codigos, String usuarioId, String tokenIdempotencia) {
            if (codigos == null || codigos.isEmpty()) {
                throw new IllegalArgumentException("Debes indicar al menos un asiento");
            }
            Objects.requireNonNull(usuarioId, "usuarioId es obligatorio");
            Objects.requireNonNull(tokenIdempotencia, "tokenIdempotencia es obligatorio");

            Evento evento = obtenerEvento(eventoId);
            synchronized (evento) {
                expirarBloqueosInterno(evento);

                // 1. Verificación de Idempotencia
                String claveIdempotencia = usuarioId + "::" + tokenIdempotencia;
                if (evento.getTokensProcesados().containsKey(claveIdempotencia)) {
                    return Collections.unmodifiableList(evento.getTokensProcesados().get(claveIdempotencia));
                }
                
                Set<String> codigosUnicos = new HashSet<>(codigos);
                if (codigosUnicos.size() != codigos.size()) {
                    throw new IllegalArgumentException("La lista de asientos contiene duplicados");
                }

    List<Asiento> objetivo = new ArrayList<>();
                for (String codigo : codigos) {
                    Asiento asiento = evento.getAsientos().get(codigo);
                    if (asiento == null) {
                        throw new IllegalArgumentException("Asiento inexistente: " + codigo);
                    }
                    if (asiento.getEstado() != EstadoAsiento.BLOQUEADO || !usuarioId.equals(asiento.getPropietarioId())) {
                        throw new IllegalStateException("El asiento " + codigo + " no está bloqueado por el usuario " + usuarioId);
                    }
                    objetivo.add(asiento);
                }


                Map<String, Asiento> snapshots = new HashMap<>();
                for (Asiento a : objetivo) {
                    snapshots.put(a.getCodigo(), a.copiar());
                }
                try {
                    for (Asiento a : objetivo) {
                        a.estado = EstadoAsiento.RESERVADO;
                        a.expiracionBloqueo = null;
                    }

                   auditoriaHook.registrar(eventoId, usuarioId, codigos, tokenIdempotencia);

                    List<String> confirmados = new ArrayList<>(codigos);
                    evento.getTokensProcesados().put(claveIdempotencia, confirmados);
                    return Collections.unmodifiableList(confirmados);

                } catch (RuntimeException ex) {

                    for (Asiento a : objetivo) {
                        a.restaurarDesde(snapshots.get(a.getCodigo()));
                    }
                    throw ex;
                }
            }
        }

        public boolean cancelarReserva(String eventoId, String codigoAsiento, String usuarioId) {
            Evento evento = obtenerEvento(eventoId);
            synchronized (evento) {
                expirarBloqueosInterno(evento);
                Asiento asiento = evento.getAsientos().get(codigoAsiento);
                if (asiento == null) {
                    throw new IllegalArgumentException("Asiento inexistente: " + codigoAsiento);
                }

                if ((asiento.getEstado() == EstadoAsiento.RESERVADO || asiento.getEstado() == EstadoAsiento.BLOQUEADO)
                        && usuarioId.equals(asiento.getPropietarioId())) {
                    asiento.estado = EstadoAsiento.DISPONIBLE;
                    asiento.propietarioId = null;
                    asiento.expiracionBloqueo = null;
                    return true;
                }
                return false;
            }
        }

        public void assertInvariantes(String eventoId) {
            Evento evento = obtenerEvento(eventoId);
            synchronized (evento) {
                int total = evento.getAsientos().size();
                if (total != evento.getCapacidadTotal()) {
                    throw new AssertionError("Invariante violada: capacidad alterada");
                }

                int disponibles = 0;
                int bloqueados = 0;
                int reservados = 0;

                for (Asiento a : evento.getAsientos().values()) {
                    switch (a.getEstado()) {
                        case DISPONIBLE:
                            disponibles++;
                            if (a.getPropietarioId() != null || a.getExpiracionBloqueo() != null) {
                                throw new AssertionError("Asiento DISPONIBLE con metadatos residuales: " + a.getCodigo());
                            }
                            break;
                        case BLOQUEADO:
                            bloqueados++;
                            if (a.getPropietarioId() == null || a.getExpiracionBloqueo() == null) {
                                throw new AssertionError("Asiento BLOQUEADO sin propietario o expiración: " + a.getCodigo());
                            }
                            break;
                        case RESERVADO:
                            reservados++;
                            if (a.getPropietarioId() == null || a.getExpiracionBloqueo() != null) {
                                throw new AssertionError("Asiento RESERVADO inválido: " + a.getCodigo());
                            }
                            break;
                    }
                }

                if (disponibles + bloqueados + reservados != evento.getCapacidadTotal()) {
                    throw new AssertionError("Invariante violada: suma de estados != capacidad total");
                }
            }
        }
    }


    public static void main(String[] args) throws Exception {
        System.out.println("=== INICIANDO SUITE DE PRUEBAS DINÁMICAS ===");

        ejecutarPruebaExpiracionYIdempotencia();
        ejecutarPruebaConcurrencia();
        ejecutarPruebaRollback();
        ejecutarPruebaAleatoria();

        System.out.println("=== TODAS LAS PRUEBAS SUPERADAS CON ÉXITO ===");
    }

    private static void ejecutarPruebaExpiracionYIdempotencia() {
        System.out.print("[1/4] Prueba de expiración TTL e idempotencia... ");
        RelojSimulado reloj = new RelojSimulado(Instant.parse("2025-01-01T10:00:00Z"));
        ReservaService service = new ReservaService(reloj);
        service.registrarEvento(new Evento("CONF-JAVA", 5));

        boolean blq1 = service.bloquearAsiento("CONF-JAVA", "A1", "user1", 30);
        assertTrue(blq1, "user1 debería poder bloquear A1");

        reloj.avanzarSegundos(29);
        boolean blq2Antes = service.bloquearAsiento("CONF-JAVA", "A1", "user2", 30);
        assertTrue(!blq2Antes, "user2 no debe poder tomar un asiento con bloqueo vigente");

        reloj.avanzarSegundos(1);
        boolean blq2Despues = service.bloquearAsiento("CONF-JAVA", "A1", "user2", 60);
        assertTrue(blq2Despues, "user2 debe poder bloquear A1 tras expirar el TTL");

        List<String> res1 = service.confirmarReserva("CONF-JAVA", List.of("A1"), "user2", "tok-999");
        List<String> res2 = service.confirmarReserva("CONF-JAVA", List.of("A1"), "user2", "tok-999");
        assertTrue(res1.equals(res2) && res1.size() == 1, "La idempotencia debe devolver el mismo resultado sin fallar");

        service.assertInvariantes("CONF-JAVA");
        System.out.println("OK");
    }

    private static void ejecutarPruebaConcurrencia() throws InterruptedException {
        System.out.print("[2/4] Prueba de estrés concurrente (50 hilos compitiendo)... ");
        RelojSimulado reloj = new RelojSimulado(Instant.now());
        ReservaService service = new ReservaService(reloj);
        service.registrarEvento(new Evento("ROCK-FEST", 10));

        int numHilos = 50;
        ExecutorService pool = Executors.newFixedThreadPool(numHilos);
        CountDownLatch listo = new CountDownLatch(numHilos);
        CountDownLatch disparo = new CountDownLatch(1);
        CountDownLatch terminado = new CountDownLatch(numHilos);
        AtomicInteger ganadores = new AtomicInteger(0);

        for (int i = 0; i < numHilos; i++) {
            final String usuario = "hilo-" + i;
            pool.submit(() -> {
                listo.countDown();
                try {
                    disparo.await();
                    if (service.bloquearAsiento("ROCK-FEST", "A1", usuario, 60)) {
                        service.confirmarReserva("ROCK-FEST", List.of("A1"), usuario, "tok-" + usuario);
                        ganadores.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    terminado.countDown();
                }
            });
        }

        listo.await();
        disparo.countDown();
        terminado.await();
        pool.shutdown();
        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS), "El pool debe cerrarse limpiamente");

        assertTrue(ganadores.get() == 1, "Exactamente 1 hilo debe ganar el asiento, pero ganaron: " + ganadores.get());
        service.assertInvariantes("ROCK-FEST");
        System.out.println("OK (Ganadores: " + ganadores.get() + ")");
    }

    private static void ejecutarPruebaRollback() {
        System.out.print("[3/4] Prueba de rollback atómico ante fallo inyectado... ");
        RelojSimulado reloj = new RelojSimulado(Instant.now());
        ReservaService service = new ReservaService(reloj);
        Evento evento = new Evento("TEATRO", 4);
        service.registrarEvento(evento);

        service.bloquearAsiento("TEATRO", "A1", "ana", 60);
        service.bloquearAsiento("TEATRO", "A2", "ana", 60);

        service.setAuditoria((ev, usr, cods, tok) -> {
            throw new RuntimeException("Error simulado de conexión con Base de Datos");
        });

        boolean falloCapturado = false;
        try {
            service.confirmarReserva("TEATRO", List.of("A1", "A2"), "ana", "tok-ana-1");
        } catch (RuntimeException ex) {
            falloCapturado = true;
        }

        assertTrue(falloCapturado, "Debió lanzarse la excepción simulada");

        Asiento a1 = evento.getAsientos().get("A1");
        Asiento a2 = evento.getAsientos().get("A2");
        assertTrue(a1.getEstado() == EstadoAsiento.BLOQUEADO && "ana".equals(a1.getPropietarioId()),
                "A1 debió revertirse a BLOQUEADO por ana");
        assertTrue(a2.getEstado() == EstadoAsiento.BLOQUEADO && "ana".equals(a2.getPropietarioId()),
                "A2 debió revertirse a BLOQUEADO por ana");

        service.assertInvariantes("TEATRO");
        System.out.println("OK");
    }

    private static void ejecutarPruebaAleatoria() {
        long semilla = 42L;
        System.out.print("[4/4] Prueba basada en propiedades (500 ops aleatorias, semilla=" + semilla + ")... ");
        RelojSimulado reloj = new RelojSimulado(Instant.parse("2025-05-01T00:00:00Z"));
        ReservaService service = new ReservaService(reloj);
        int capacidad = 15;
        service.registrarEvento(new Evento("PROP-TEST", capacidad));

        Random rnd = new Random(semilla);
        String[] usuarios = {"u1", "u2", "u3", "u4", "u5"};

        for (int i = 0; i < 500; i++) {
            String usuario = usuarios[rnd.nextInt(usuarios.length)];
            String asiento = "A" + (1 + rnd.nextInt(capacidad));
            int accion = rnd.nextInt(4);

            try {
                switch (accion) {
                    case 0:
                        service.bloquearAsiento("PROP-TEST", asiento, usuario, 10 + rnd.nextInt(50));
                        break;
                    case 1:
                                                     service.confirmarReserva("PROP-TEST", List.of(asiento), usuario, "tok-" + i);
                        break;
                    case 2:
                        service.cancelarReserva("PROP-TEST", asiento, usuario);
                        break;
                    case 3:
                        reloj.avanzarSegundos(5 + rnd.nextInt(25));
                        service.expirarBloqueos("PROP-TEST");
                        break;
                }
            } catch (IllegalStateException | IllegalArgumentException ignorada) {
}

            service.assertInvariantes("PROP-TEST");
        }
        System.out.println("OK");
    }

    private static void assertTrue(boolean condicion, String mensaje) {
        if (!condicion) {
            throw new AssertionError("Fallo en aserción: " + mensaje);
        }
    }
}
