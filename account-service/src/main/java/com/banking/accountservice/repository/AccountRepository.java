package com.banking.accountservice.repository;

import com.banking.accountservice.entity.Account;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.math.BigDecimal;
import java.util.Optional;

public interface AccountRepository extends JpaRepository<Account,String> {
    boolean existsByEmail(String email);

    boolean existsByAccountNumber(String accountNumber);

    Optional<Account> findByAccountNumber(String accountNumber);

    @Modifying(clearAutomatically = true)
    @Query(value = "UPDATE accounts set balance = balance - :amount " +
    "WHERE account_number = :accountNumber AND balance >= :amount AND status = 'active'",nativeQuery = true)
    int deduct(@Param("accountNumber") String accountNumber, @Param("amount") BigDecimal amount);
}
