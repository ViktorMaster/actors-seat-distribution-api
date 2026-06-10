package org.example;

import org.example.auth.AuthService;
import org.example.auth.DuplicateUsernameException;
import org.example.persistence.OfferRegistryRepository;
import org.example.persistence.UserRepository;
import org.example.model.OfferListing;
import org.example.model.Role;
import org.example.model.User;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

// In-memory UserRepository / OfferRegistryRepository / AuthService for tests without a real Postgres.
public final class TestServices {

    public final UserRepository userRepository;
    public final OfferRegistryRepository offerRegistry;
    public final AuthService authService;

    public TestServices() {
        ConcurrentHashMap<String, User> byUsername = new ConcurrentHashMap<>();
        ConcurrentHashMap<UUID, User> byApplicantId = new ConcurrentHashMap<>();

        userRepository = new UserRepository(null) {
            @Override
            public void insert(User user) {
                if (byUsername.putIfAbsent(user.username(), user) != null) {
                    throw new DuplicateUsernameException(user.username());
                }
                byApplicantId.put(user.applicantId(), user);
            }

            @Override
            public Optional<User> findByUsername(String username) {
                return Optional.ofNullable(byUsername.get(username));
            }

            @Override
            public Optional<User> findByApplicantId(UUID applicantId) {
                return Optional.ofNullable(byApplicantId.get(applicantId));
            }

            @Override
            public void markActivated(UUID applicantId, String passwordHash) {
                User existing = byApplicantId.get(applicantId);
                if (existing == null) return;
                User updated = new User(
                        existing.applicantId(), existing.username(), passwordHash,
                        existing.role(), true, null);
                byUsername.put(updated.username(), updated);
                byApplicantId.put(updated.applicantId(), updated);
            }

            @Override
            public boolean adminExists() {
                return byUsername.values().stream().anyMatch(u -> u.role() == Role.ADMIN);
            }

            @Override
            public Map<UUID, String> findUsernames(Set<UUID> applicantIds) {
                Map<UUID, String> result = new HashMap<>();
                if (applicantIds == null) return result;
                for (UUID id : applicantIds) {
                    User u = byApplicantId.get(id);
                    if (u != null) result.put(id, u.username());
                }
                return result;
            }
        };

        // Insertion-ordered so listAll()/list() mirror the real "ORDER BY created_at".
        java.util.LinkedHashMap<UUID, OfferListing> offersById = new java.util.LinkedHashMap<>();

        offerRegistry = new OfferRegistryRepository(null) {
            @Override
            public void insert(UUID id, String name, int seatLimit,
                               String university, String faculty, String speciality, String city) {
                synchronized (offersById) {
                    offersById.put(id, new OfferListing(id, name, seatLimit,
                            university, faculty, speciality, city));
                }
            }

            @Override
            public Optional<OfferListing> findById(UUID id) {
                synchronized (offersById) {
                    return Optional.ofNullable(offersById.get(id));
                }
            }

            @Override
            public List<OfferListing> listAll() {
                synchronized (offersById) {
                    return new ArrayList<>(offersById.values());
                }
            }

            @Override
            public Map<UUID, OfferListing> findByIds(Set<UUID> ids) {
                Map<UUID, OfferListing> result = new HashMap<>();
                if (ids == null) return result;
                synchronized (offersById) {
                    for (UUID id : ids) {
                        OfferListing o = offersById.get(id);
                        if (o != null) result.put(id, o);
                    }
                }
                return result;
            }

            @Override
            public OfferPage list(OfferFilter filter, int page, int size) {
                List<OfferListing> all;
                synchronized (offersById) {
                    all = new ArrayList<>(offersById.values());
                }
                List<OfferListing> matched = all.stream()
                        .filter(o -> matches(filter == null ? null : filter.university(), o.university()))
                        .filter(o -> matches(filter == null ? null : filter.faculty(), o.faculty()))
                        .filter(o -> matches(filter == null ? null : filter.speciality(), o.speciality()))
                        .filter(o -> matches(filter == null ? null : filter.city(), o.city()))
                        .toList();
                long total = matched.size();
                int from = Math.min((int) Math.min((long) page * size, Integer.MAX_VALUE), matched.size());
                int to = Math.min(from + size, matched.size());
                return new OfferPage(new ArrayList<>(matched.subList(from, to)), page, size, total);
            }

            private boolean matches(String needle, String value) {
                if (needle == null || needle.isBlank()) return true;
                return value != null && value.toLowerCase().contains(needle.trim().toLowerCase());
            }
        };

        authService = new AuthService(userRepository);
    }
}