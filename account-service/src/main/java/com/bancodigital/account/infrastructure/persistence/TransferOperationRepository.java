package com.bancodigital.account.infrastructure.persistence;

import com.bancodigital.account.domain.TransferOperation;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface TransferOperationRepository extends JpaRepository<TransferOperation, UUID> {
}
