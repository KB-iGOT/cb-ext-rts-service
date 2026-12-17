package com.igot.cb.rtsapi.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.integration.CachedProgramClient;
import com.igot.cb.rtsapi.integration.ProgramClient;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl.StoredInteraction;
import com.igot.cb.rtsapi.search.QuestionGroupLocator;
import com.igot.cb.rtsapi.support.SessionResources;
import com.igot.cb.rtsapi.support.SessionResources.SessionResourceLink;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Finds the interaction a run (program, session, optional batch) refers to, including one linked from another program
 * ("Use existing"):
 * <ol>
 * <li>an interaction of the run's own program, in any of its sessions (as before);</li>
 * <li>else one the run's session links: an entry for it in the program's sessionResources (Content Creator) or in the
 * batch's batch_attributes.sessionDetails_v2 (Program Coordinator). Without such an entry nothing is found, so an
 * interaction can't be reached just by knowing its id;</li>
 * <li>where it lives: the entry's sourceProgramId / sourceSessionId, else the library index by id (an entry's
 * sourceSessionId must then match);</li>
 * <li>its row there, only if program-level: a batch interaction belongs to its own batch and is not reusable.</li>
 * </ol>
 * Empty when not found; callers decide the error (404). Status (deleted, locked) is left to the callers too.
 */
@Component
public class SourceResolver {

    private static final Logger log = LoggerFactory.getLogger(SourceResolver.class);

    private final ProgramClient programs;
    private final BatchRepositoryImpl batches;
    private final QuestionGroupRepositoryImpl groups;
    private final QuestionGroupLocator locator;
    private final ObjectMapper mapper;

    public SourceResolver(@Qualifier(CachedProgramClient.BEAN) ProgramClient programs, BatchRepositoryImpl batches,
            QuestionGroupRepositoryImpl groups, QuestionGroupLocator locator, ObjectMapper mapper) {
        this.programs = programs;
        this.batches = batches;
        this.groups = groups;
        this.locator = locator;
        this.mapper = mapper;
    }

    /** The interaction for this run; batchId may be null (then only the program's sessionResources is looked at). */
    public Mono<StoredInteraction> resolve(String programId, String sessionId, String batchId, String groupId) {
        return groups.findGroupInProgram(programId, groupId)
                .switchIfEmpty(Mono.defer(() -> linked(programId, sessionId, batchId, groupId)));
    }

    /**
     * Steps 2-4 only: an interaction this session links in its metadata (from another session of the program or from
     * another program). The program is read here (cached); callers that already hold it use the ProgramView overload.
     */
    public Mono<StoredInteraction> linked(String programId, String sessionId, String batchId, String groupId) {
        return find(programId, programs.readProgram(programId, sessionId), sessionId, batchId, groupId);
    }

    /**
     * As {@link #linked(String, String, String, String)}, with the program the caller has already read, so it is not
     * read again. Used alone by #2 Read, where a session that doesn't link the interaction must not reach it.
     */
    public Mono<StoredInteraction> linked(String programId, ProgramView program, String sessionId, String batchId,
            String groupId) {
        return find(programId, Mono.just(program), sessionId, batchId, groupId);
    }

    private Mono<StoredInteraction> find(String programId, Mono<ProgramView> program, String sessionId, String batchId,
            String groupId) {
        return link(programId, program, sessionId, batchId, groupId)
                .flatMap(link -> source(link, groupId))
                .flatMap(at -> groups.findGroup(at.programId(), at.sessionId(), groupId))
                .filter(g -> {
                    if (g.batchId() != null) {
                        log.info("Linked interaction is a batch interaction, not reusable: group={} its batch={} "
                                + "run program={} session={}", groupId, g.batchId(), programId, sessionId);
                        return false;
                    }
                    return true;
                })
                .doOnNext(g -> log.info("Linked interaction found: group={} at program={} session={} for program={} "
                        + "session={} batch={}", groupId, g.programId(), g.sessionId(), programId, sessionId, batchId));
    }

    /** The session's entry for the interaction: the program's sessionResources first, then the batch's metadata. */
    private Mono<SessionResourceLink> link(String programId, Mono<ProgramView> program, String sessionId,
            String batchId,
            String groupId) {
        Mono<SessionResourceLink> inProgram = program.flatMap(p -> Mono.justOrEmpty(p.findSessionResource(sessionId,
                groupId)));
        if (batchId == null) {
            return inProgram;
        }
        return inProgram.switchIfEmpty(Mono.defer(() -> batches.findBatchAttributes(programId, batchId)
                .flatMap(json -> Mono.justOrEmpty(SessionResources.findInBatch(parse(json, batchId), sessionId,
                        groupId)))));
    }

    /** Where the interaction lives: from the entry, else from the library index. */
    private Mono<QuestionGroupLocator.Location> source(SessionResourceLink link, String groupId) {
        if (link.hasSource()) {
            return Mono.just(new QuestionGroupLocator.Location(link.sourceProgramId(), link.sourceSessionId()));
        }
        return locator.locate(groupId)
                .filter(at -> {
                    boolean matches = link.sourceSessionId() == null || link.sourceSessionId().equals(at.sessionId());
                    if (!matches) {
                        log.warn("Linked interaction: entry says session {} but the index says {}: group={}",
                                link.sourceSessionId(), at.sessionId(), groupId);
                    }
                    return matches;
                });
    }

    /** batch_attributes as JSON; too large or unreadable = no metadata (logged), never an error. */
    private JsonNode parse(String json, String batchId) {
        if (json.length() > Constants.MAX_BATCH_ATTRIBUTES_CHARS) {
            log.warn("batch_attributes of batch {} too large to read ({} chars)", batchId, json.length());
            return null;
        }
        try {
            return mapper.readTree(json);
        } catch (JsonProcessingException e) {
            log.warn("batch_attributes of batch {} unreadable: {}", batchId, e.getOriginalMessage());
            return null;
        }
    }
}
