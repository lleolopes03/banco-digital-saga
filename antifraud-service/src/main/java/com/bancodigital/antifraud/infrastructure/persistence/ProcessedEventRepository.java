package com.bancodigital.antifraud.infrastructure.persistence;

import com.bancodigital.antifraud.domain.ProcessedEvent;
import java.time.Instant;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, UUID> {

    /**
     * Registra o evento e devolve 1, ou 0 se já estava registrado. Se outra transação estiver processando o mesmo
     * evento, espera ela terminar antes de decidir.
     */
    @Modifying
    @Query(value = "INSERT INTO processed_events (event_id, processed_at) VALUES (:eventId, :agora) "
            + "ON CONFLICT (event_id) DO NOTHING", nativeQuery = true)
    int registrarSeNovo(@Param("eventId") UUID eventId, @Param("agora") Instant agora);

    /** Retenção: apaga em lote registros de deduplicação anteriores ao limite. */
    @Modifying
    @Query(value = "DELETE FROM processed_events WHERE event_id IN (SELECT event_id FROM processed_events "
            + "WHERE processed_at < :limite LIMIT :lote)", nativeQuery = true)
    int apagarProcessadosAntesDe(@Param("limite") Instant limite, @Param("lote") int lote);}
