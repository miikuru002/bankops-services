package com.bank.dispatchconsumer.domain.service;

import com.bank.dispatchconsumer.domain.entity.CardReplacementEntity;
import com.bank.dispatchconsumer.domain.mapper.EntityMapper;
import com.bank.dispatchconsumer.domain.model.CardReplacementEvent;
import com.bank.dispatchconsumer.domain.repo.CardReplacementRepository;
import com.bank.dispatchconsumer.domain.repo.SnapshotCacheRepository;
import com.bank.dispatchconsumer.infrastructure.kafka.DltProducer;
import com.bank.dispatchconsumer.infrastructure.kafka.EventMessage;
import com.bank.dispatchconsumer.infrastructure.kafka.KafkaRxConsumer;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.schedulers.Schedulers;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class ProcessingService {
    private final KafkaRxConsumer consumer;               // Suscripción a Kafka (reactivo con RxJava/Reactor)
    private final CardReplacementRepository mongoRepo;    // Repositorio en MongoDB
    private final SnapshotCacheRepository cacheRepo;      // Redis: snapshots de producer
    private final DltProducer dlt;                        // Publicar en Dead Letter Topic si falla
    private final EntityMapper mapper;                    // Convierte Avro Event → Entity (Mongo)
    private final ObjectMapper json = new ObjectMapper(); // Para serializar JSON

    private Disposable subscription;

    @PostConstruct
    public void start() {
        //Se inicia al arrancar la app.
        //Se suscribe al stream de eventos Kafka (consumer.stream()).
        //Procesa en un pool IO (Schedulers.io()).
        //flatMapCompletable(this::routeAndProcess, ..., 4) → procesa eventos concurrentes hasta 4 al mismo tiempo.
        //Si algo falla a nivel global, lo loguea.
        //Este método es el arranque de tu pipeline reactivo de consumo.
        subscription = consumer.stream()
                .observeOn(Schedulers.io())
                .flatMapCompletable(this::routeAndProcess, /*delayErrors*/ false, /*maxConcurrency*/ 4)
                .subscribe(
                        () -> log.info("Stream completed"),
                        err -> log.error("Stream error", err)
                );
    }

    private Completable routeAndProcess(EventMessage<CardReplacementEvent> msg) {
        return Completable.defer(() -> {
            try {
                CardReplacementEvent ev = msg.getPayload();
                if (ev == null || ev.getRequestId() == null) {
                    return sendToDltAndAck("unknown", safeJson(msg.getRawKafkaValue()), msg);
                }

                int attempt = ev.getAttemptNumber() == null ? 1 : ev.getAttemptNumber();
                return (attempt <= 1 ? handleFirstAttempt(ev, msg) : handleSecondAttempt(ev, msg))
                        .onErrorResumeNext(err -> {
                            log.error("Error processing requestId={}", ev.getRequestId(), err);
                            return sendToDltAndAck(ev.getRequestId(), safeJson(ev), msg);
                        });

            } catch (Throwable t) {
                log.error("Fatal error before routing", t);
                return Completable.fromAction(msg::ack);
            }
        });
    }

    /** 1ra vez → persistir en Mongo (si no existe) y despachar
     * Si ya existe en Mongo → es duplicado → solo hace ACK.
     * Si no existe → lo inserta (persistAndDispatch) con estado "DISPATCHED".
     * */
    private Completable handleFirstAttempt(CardReplacementEvent ev, EventMessage<CardReplacementEvent> msg) {
        return mongoRepo.existsByRequestId(ev.getRequestId())
                .flatMapCompletable(exists -> exists
                        ? ackDuplicate(ev, msg)
                        : persistAndDispatch(ev, "DISPATCHED", msg));
    }

    /** 2da vez → leer snapshot Redis (si hay), upsert Mongo y despachar
     * Lee snapshot desde Redis (guardado por el producer).
     * Si no existe → usa el evento Avro original.
     * mergeSnapshot → combina snapshot JSON + Avro (snapshot tiene prioridad).
     * MongoDB:
     * Si ya existía → hace update (updateAndDispatch).
     * Si no → hace insert (persistAndDispatch).
     * Esto asegura consistencia incluso si el primer intento falló.
     * */
    private Completable handleSecondAttempt(CardReplacementEvent ev, EventMessage<CardReplacementEvent> msg) {
        return cacheRepo.getSnapshotJson(ev.getRequestId())
                .defaultIfEmpty(safeJson(ev))
                .flatMapCompletable(snapshotJson -> {
                    CardReplacementEvent enriched = mergeSnapshot(snapshotJson, ev);
                    return mongoRepo.existsByRequestId(ev.getRequestId())
                            .flatMapCompletable(exists ->
                                    exists ? updateAndDispatch(enriched, "DISPATCHED_CACHE", msg)
                                            : persistAndDispatch(enriched, "DISPATCHED_CACHE", msg)
                            );
                });
    }

    private Completable ackDuplicate(CardReplacementEvent ev, EventMessage<CardReplacementEvent> msg) {
        return Completable.fromAction(() -> {
            log.warn("Duplicate (1st attempt) requestId={}, ack only", ev.getRequestId());
            msg.ack();
        });
    }

    private Completable persistAndDispatch(CardReplacementEvent ev, String status, EventMessage<CardReplacementEvent> msg) {
        CardReplacementEntity entity = mapper.toEntity(ev);
        entity.setStatus(status);

        return mongoRepo.save(entity)
                .flatMapCompletable(saved -> simulateDispatch(ev))
                .andThen(Completable.fromAction(msg::ack));
    }

    private Completable updateAndDispatch(CardReplacementEvent ev, String status, EventMessage<CardReplacementEvent> msg) {
        CardReplacementEntity entity = mapper.toEntity(ev);
        entity.setStatus(status);
        entity.setProcessedAt(Instant.now().toEpochMilli());

        return mongoRepo.save(entity)
                .flatMapCompletable(saved -> simulateDispatch(ev))
                .andThen(Completable.fromAction(msg::ack));
    }

    /** Simula el despacho externo
     * Simula una llamada externa (ej. a un core bancario) con un delay de 150ms.
     * Loguea:
     * Si salió de snapshot Redis → marca "CACHE".
     * Si fue insert directo en Mongo → marca "DB".
     * Útil en demos o pruebas para representar un sistema externo de despacho.
     */
    private Completable simulateDispatch(CardReplacementEvent ev) {
        return Completable.timer(150, TimeUnit.MILLISECONDS)
                .doOnComplete(() -> log.info("Dispatched [{}] reqId={} cust={}",
                        ev.getAttemptNumber() != null && ev.getAttemptNumber() > 1 ? "CACHE" : "DB",
                        ev.getRequestId(), ev.getCustomerId()));
    }

    //Si el procesamiento falla, manda el mensaje al Dead Letter Topic (DLT) usando dlt.send.
    //Después, ACK en Kafka → evita bloquear el consumidor.
    //Garantiza que ningún mensaje se pierda: o se procesa bien o termina en el DLT.
    private Completable sendToDltAndAck(String key, String jsonPayload, EventMessage<?> msg) {
        return Completable.fromPublisher(dlt.send(key, jsonPayload))
                .andThen(Completable.fromAction(msg::ack));
    }

    //Serializa cualquier objeto a JSON con Jackson.
    //Si falla → devuelve "{}" en vez de romper el flujo.
    //Sirve para logs o para mandar payloads al DLT.
    private String safeJson(Object o) {
        try { return json.writeValueAsString(o); }
        catch (Exception e) { return "{}"; }
    }

    /** Merge: snapshot (JSON) tiene prioridad; cae al evento si falta algo
     * Reconstruye el evento final usando el snapshot guardado en Redis.
     ** Recorre cada campo del JSON:
     ** Si está en el snapshot → lo usa.
     ** Si no está → cae al valor original del evento Avro (base).
     ** Ejemplo: si Redis tiene dirección de entrega y el Avro no, el merge la añade.
     ** Si el snapshot es inválido → usa directamente el evento Avro original.
     * Esto asegura que el segundo intento pueda reconstituir la información completa aunque Kafka solo reenvíe parte del evento.
     * */
    private CardReplacementEvent mergeSnapshot(String jsonSnap, CardReplacementEvent base) {
        try {
            var t = json.readTree(jsonSnap);
            var out = new CardReplacementEvent();
            out.setEventId(t.has("eventId") ? t.get("eventId").asText(base.getEventId()) : base.getEventId());
            out.setRequestId(t.has("requestId") ? t.get("requestId").asText(base.getRequestId()) : base.getRequestId());
            out.setCustomerId(t.has("customerId") ? t.get("customerId").asText(base.getCustomerId()) : base.getCustomerId());
            out.setCardPANMasked(t.has("cardPANMasked") ? t.get("cardPANMasked").asText(base.getCardPANMasked()) : base.getCardPANMasked());
            out.setReasonCode(t.has("reasonCode") ? t.get("reasonCode").asText(base.getReasonCode()) : base.getReasonCode());
            out.setPriority(t.has("priority") ? t.get("priority").asText(base.getPriority()) : base.getPriority());
            out.setBranchCode(t.has("branchCode") ? t.get("branchCode").asText(base.getBranchCode()) : base.getBranchCode());
            out.setDeliveryAddress(t.has("deliveryAddress") ? t.get("deliveryAddress").asText(base.getDeliveryAddress()) : base.getDeliveryAddress());
            long ts = t.has("requestedAt")
                    ? t.get("requestedAt").asLong(base.getRequestedAt() == null ? 0 : base.getRequestedAt().toEpochMilli())
                    : (base.getRequestedAt() == null ? 0 : base.getRequestedAt().toEpochMilli());
            out.setRequestedAt(Instant.ofEpochMilli(ts));
            out.setAttemptNumber(t.has("attemptNumber")
                    ? t.get("attemptNumber").asInt(base.getAttemptNumber() == null ? 1 : base.getAttemptNumber())
                    : (base.getAttemptNumber() == null ? 1 : base.getAttemptNumber()));
            out.setCorrelationId(t.has("correlationId") ? t.get("correlationId").asText(base.getCorrelationId()) : base.getCorrelationId());
            out.setStatus(t.has("status") ? t.get("status").asText(base.getStatus()) : base.getStatus());
            return out;
        } catch (Exception e) {
            log.warn("Snapshot inválido; uso base Avro. {}", e.toString());
            return base;
        }
    }
}