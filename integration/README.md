# integration

Tests that cross more than one component. The main one is the **whole-system
fixture**: a test starts the four real processes through `tetral-server` on a
real PostgreSQL, calls the public address as a developer does, and reads the
rows. A path of the product is proven by one such test.

| In this folder | What it is |
| --- | --- |
| `engine_chain_*_test.go` | the whole-system fixture and its tests (this README) |
| `static/` | rules of the repository checked without running it: which package may hold what, the census of `runtimeapi`'s calls, the table of unproven delivery paths against the Runtime's handlers |
| `fakeprovider/` | the model provider of these tests and the Gateway's test bundle that reaches it ([its README](fakeprovider/README.md)) |
| `enginetest/` | test clients of the public API and of the machine protocol, which check every answer against the API file ([its README](enginetest/README.md)) |
| `transporttest/`, `transport_probe_*`, `protected_*` | connections under faults and with TLS to PostgreSQL and the object store ([its README](transporttest/README.md)) |

## Run the whole-system tests

You need Go, Rust and Bun as the [front page](../README.md#getting-started)
says, Docker for the PostgreSQL below (or a PostgreSQL 18 of your own), and
`bun` on `PATH`.

**1. A PostgreSQL the tests may create databases on.** Each test makes its own
database and removes it, so it needs an account that can create databases and
roles. The repository's compose file gives one:

```bash
docker compose up -d --wait
export TETRAL_TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:7799/postgres?sslmode=disable'
```

**2. The programs.** The tests start built programs; they do not build them.

```bash
make build
export TETRAL_TEST_ENGINE_BIN="$PWD/bin"
```

`make build` puts `tetral-server`, `tetral-entry`, `tetral-agent-controller`,
`tetral-auth-policy`, `tetral-agent-runtime` and `gateway.js` there, and installs
the fake provider's packages. After a change, build again: a test runs what is in
that folder, not the source.

The tests of a command under review run the production Runtime with its
approval reviewer. The reviewer's requests reach the fake provider on the
Responses route under the OpenAI platform key of the test, and the test
scripts each review's answer: see "A reviewer's request" in the
[fake provider's README](fakeprovider/README.md).

**3. The tests.**

```bash
go test ./integration -count=1 -timeout 20m -run 'TestEngineChain' -v
```

Without `TETRAL_TEST_ENGINE_BIN` the tests skip. The two database tests of
the launcher (`engine_chain_launcher_databases_test.go`) start a PostgreSQL of
their own in Docker, the second with `docker compose` under a project name of
its own.

Each test uses a home folder of its own under the test's temporary directory
and a free block of 50 ports between 10000 and 31999, below the ports the
system gives to outgoing connections. The blocks are given in turn and a
block returns when its test has ended, so no two tests that run at once hold
the same one, and nothing
touches `.tetral-server/` or the ports 7700 to 7799 of a system you run
yourself.

## The tests

| Test | File | What it proves |
| --- | --- | --- |
| `TestEngineChainInitWorkspacesStartStopAndRepeat` | `engine_chain_launcher_test.go` | `init`, two workspaces, `start`, `stop`, and each of them repeated |
| `TestEngineChainInterruptedInitFinishesOnItsRetry` | `engine_chain_launcher_test.go` | an `init` stopped half way is finished by the next |
| `TestEngineChainAFailedChildFailsTheStartAndLeavesNoProcess` | `engine_chain_launcher_test.go` | a process that cannot start fails `start`, and nothing is left running |
| `TestEngineChainOnAGivenDatabaseThatDemandsTLSWithNoDockerForTheLauncher` | `engine_chain_launcher_databases_test.go` | a database of the person's own that demands TLS |
| `TestEngineChainOnTheComposeFilesDatabaseWithItsOwnAccount` | `engine_chain_launcher_databases_test.go` | the compose file's database and its ordinary account |
| `TestEngineChainEachCredentialOnItsOwnPathsThroughTheEntry` | `engine_chain_credentials_test.go` | an API key, an exchanged token and a connection key each open their own routes and no other |
| `TestEngineChainARoleTokenAndAUserCredentialAreNeverTakenForEachOther` | `engine_chain_credentials_test.go` | a process's role token opens no public route, and a developer's credential opens no call between processes |
| `TestEngineChainASilentRuntimeIsRetiredAndItsSessionsAndInputsHandedBack` | `engine_chain_runtime_loss_test.go` | a Runtime killed while the model answers two of its Sessions is retired within the freshness time: each open turn is ended as failed and marked rescheduled, the message it had not taken is owed again, the model sees both requests dropped, the killed Runtime's late report and write change nothing, and the other Runtime's turn is answered and asked once |
| `TestEngineChainARuntimeStartedAgainAsksItsOpenTurnAgainAndTakesItsOwedInputsOnce` | `engine_chain_runtime_loss_test.go` | a Runtime killed while the model answers is started again: the open turn is asked again without the message behind it and answered, the message behind it then gets its own turn, and each event, row and reply is stored once |
| `TestEngineChainANewIncarnationWhileTheOldLivesTakesTheRuntimeAtItsFirstAcceptingReport` | `engine_chain_runtime_loss_test.go` | a second start of the same Runtime retires the first at its first report; the turn answered before it stays, and the next message is answered by the new one |
| `TestEngineChainAMessageWithNoRuntimeUsesNoTryAndReachesTheFirstRuntime` | `engine_chain_runtime_placement_test.go` | with no Runtime a message stays owed and uses no try; the first Runtime gets it and the model answers it |
| `TestEngineChainRuntimesOfDifferentCapacitiesOnOneHost` | `engine_chain_runtime_placement_test.go` | Sessions are placed up to each Runtime's capacity and answered; one more waits, also while the only Runtime with a free place is down, and is answered once that Runtime is started again; the model is asked once for each Session |
| `TestEngineChainAProviderKeyFromStandardInputIsRecoveredByTheGatewaysPoolAfterARestart` | `engine_chain_provider_keys_test.go` | a model key given on standard input is in no file of the home and is found again after a restart |
| `TestACrossingOperationLeavesOrdinaryReadsInTheirWorkspace` | `engine_chain_workspace_crossing_test.go` | one workspace's reads are untouched by another workspace's work |
| `TestEngineChainAnIdleSessionIsArchivedWhileItsMessageWaitsAndTheMessageIsVoided` | `engine_chain_archive_test.go` | a Session that shows idle is archived though no Runtime has taken its message; the message is voided and no Runtime gets it later |
| `TestEngineChainAnIdleThreadIsArchivedWhileItsMessageWaitsAndTheMessageIsVoided` | `engine_chain_archive_test.go` | the same for a thread's archive |
| `TestEngineChainAnIdleSessionIsArchivedWhileARuntimeHoldsItsMessageAndTheRuntimeLetsTheVoidedMessageGo` | `engine_chain_archive_test.go` | the same while a Runtime holds the message, its first write held on the way to Agent Controller: the archive voids the message, the Runtime's start of a run is answered stale, the Runtime writes nothing more, the Session stays idle and archived with no error event, and its binding is released |
| `TestEngineChainAThreadArchiveAndARuntimesStartOfARunAtTheSameTimeBothEndWithNoInternalError` | `engine_chain_archive_test.go` | a thread's archive and the Runtime's start of a run for that thread's message: once the message's delivery to the Runtime is recorded the test locks the binding, and holds it until `pg_stat_activity` shows the start's own statement, the lock of the Runtime's binding row, waiting for the test's lock, and then the archive's own transaction, which has read `session_threads`, waiting for the Session's lock behind the start's, with the Runtime's one start of the run not yet answered: the run starts, the archive answers 409, the turn is answered, that one start is answered OK, and no internal error is recorded |
| `TestEngineChainConfigurationUpdateQueuesInArrivalOrder` | `engine_chain_configuration_queue_test.go` | two changes of an unbound Session owe nothing and its first load is under the latest generation; work stored while Agent Controller is stopped reaches the Runtime in the order it arrived: a notice, one configuration call of the latest of two changes, a notice; then a message, a notice, a change, a message; every message is then answered, every stored input is committed, the model is asked under the first turn's system prompt throughout, and its last request holds each message and each notice once, in order |
| `TestEngineChainArchivedSessionIdleReleaseFreesCapacityForNextSession` | `engine_chain_release_test.go` | on a Runtime with one place, the archive of the answered Session that holds it is followed by its release and the Runtime's cleanup, and the same process accepts and answers the next Session |
| `TestEngineChainDeletedSessionCleansBindingAttachmentsAndFreesCapacity` | `engine_chain_release_test.go` | a deleted Session, whose image message was answered, loses its binding, attachment row and stored object, its cleanup is marked finished, the same process accepts and answers the next Session, and no answer about it holds an internal word |
| `TestEngineChainAReplacedControllerExitsAndRetiresNoRuntimeByItsOwnSettings` | `engine_chain_controller_test.go` | a second Agent Controller started beside the first, after a turn was answered: the first exits, and a silent Runtime is not retired by the first's shorter freshness time |
| `TestEngineChainAReplacedControllerRenewsNoRuntimeByItsOwnSettings` | `engine_chain_controller_test.go` | a replaced Agent Controller with a longer freshness time, still running: a Runtime's report to it is refused and moves no time, and the Agent Controller in charge retires the Runtime, whose model reply is held, by its own shorter time and hands back the message that Runtime had not taken |
| `TestEngineChainAnInternalFailureOfARequestIsRecordedAndCountedOnceForTheOperator` | `engine_chain_operator_signal_test.go` | a request that fails inside answers `internal error` and leaves one operator's record and one count |
| `TestEngineChainAQuietRoutesInternalFailureIsRecordedAndCountedAndItsSuccessLeavesNoRecord` | `engine_chain_operator_signal_test.go` | a machine's heartbeat that fails inside answers 500 and leaves one operator's record and one count; one that succeeds leaves no record |
| `TestEachSessionsMachineTableCarriesItsOwnComputersFacts` | `engine_chain_vectors_test.go` | each Session's machine table and machine messages hold its own computers' facts; pins `machine-table/two-sessions-one-device.json` for the Runtime's tests |
| `TestAMessageWhoseCommandCannotFitOneDeliveryEndsUndeliveredAndTheMessagesAroundItArriveInOrder` | `engine_chain_queued_input_vectors_test.go` | a message whose command is exactly one delivery is sent and taken by the Runtime, one byte more ends undelivered with no error, its row read as ended at the moment the next message's command arrives, and the messages around it arrive in order; pins the three `queued-input` vectors for the Runtime's tests |
| `TestAMessageWithAnEmptyOrNullTextBlockIsRefusedAndStoresNothingAndTheNextMessageIsAnswered` | `engine_chain_text_block_test.go` | a message that holds an empty or a null text block is refused with 400 and stores nothing, and the message after it, with a block of one space, is answered |
| `TestAMessageIsAnsweredByTheModelThroughTheFourProcessesAndTheSessionRestsIdle` | `engine_chain_conversation_test.go` | a message is answered by one model request under the platform key, its reply is the agent's message, and the Session ends idle |
| `TestTheFirstTurnsSystemPromptStaysAndEachChangeIsToldToTheModelOnceByAHotAndByAColdRuntime` | `engine_chain_prompt_test.go` | the first turn's system prompt, written out in the test for a drive with its own Memory and Skills folders and a user and a cloud computer, is what every later turn sends; a changed drive access, an added computer and a machine's drive sync report, sent through `POST /v1/client/drive-sync`, wait without a turn and are each told once before the next message, by the Runtime that kept the thread and by one that read it from what is stored |
| `TestAnImageAndADocumentReachTheModelWhereTheirMessageHoldsThemInEveryLaterTurn` | `engine_chain_media_test.go` | a message of words, an image and words, and one of words, a PDF and words, reach the model in that order with the sent bytes, in their own turn, in the next, and in the turn of a Runtime that read the thread from what is stored; the Runtime hands Gateway each as a reference where its message holds it, the same reference before and after the read; the picture's message is listed and streamed with the sent bytes, stored as one attachment in one object |
| `TestTwoPDFsOfSixtyPagesReachAModelThatReadsAHundredWithTheOlderOneReplacedWhereItStood` | `engine_chain_media_test.go` | two PDFs of 60 pages each, the later one with a comment between `/Count` and its number, are taken by the public API in one message for a model that reads 100 pages: the provider's request holds a line that says a document was removed where the older one stood and the later one's bytes where it stood |
| `TestAPDFOfSixtyPagesIsStoredWithItsSixtyPagesAndCountsAgainstTheHundredAModelReadsHoweverItWasWritten` | `engine_chain_media_test.go`, `engine_chain_pdf_forms_test.go` | a PDF of 60 pages built in the test — saved 65 times so that it holds 65 cross-reference sections, stored with a TIFF predictor of four bits and two components, and stored through `ASCIIHexDecode` over `FlateDecode` — follows a plain PDF of 60 pages in one message for a model that reads 100 pages: in each form the public API takes the message, both attachments are stored with `pdf_page_count` 60, and the provider's request holds a line that says a document was removed where the older one stood and the later one's bytes where it stood |
| `TestAModelThatTakesNoImageIsToldSoWhereTheImageStoodAndReadsThePlainTextDocumentsWords` | `engine_chain_media_test.go` | a model that takes no image, reached with the developer's own key, gets a line that says so where the image stood and the words of a plain text document where the document stood |
| `TestAModelRequestThatFailsIsAskedAgainAfterItsDelayUntilItIsAnswered` | `engine_chain_provider_fault_test.go` | a model request refused with 429, one failed with 500 and one cut in the middle of its reply are each asked again with the same request, after the provider's own delay and then a delay doubled with each failure, until one is answered; no word of a cut reply is shown |
| `TestAModelRequestThatFailsPastItsRetriesEndsTheTurnWithAnErrorAndTheNextMessageIsAnswered` | `engine_chain_provider_fault_test.go` | a model request that fails once more than its retries ends the turn with the Session's error and `idle` for exhausted retries; the next message is answered with the unanswered one in its history |
| `TestAnInputDeliveredLateToARuntimeThatAcceptedAnInterruptIsRefusedWhenItCameBeforeTheInterruptAndTakenWhenItCameAfter` | `engine_chain_interrupt_test.go` | with the interrupt's commit held on its way to Agent Controller, the interrupt's delivery stays open and a later message is kept back; the test, in Agent Controller's place, delivers the Runtime an input from before the interrupt, refused for good as behind the interrupt, and the later message, taken; after the commit the interrupted request ends once and the later message is answered with nothing of the refused input |
| `TestAnInterruptBeforeARunCommittedItsMessageCommitsThatMessageOnceAndCancelsTheMessageThatWaited` | `engine_chain_interrupt_test.go` | a run that took a message and has its own commit held is interrupted while a second message waits: the interrupt's commit, its first answer lost and asked again the same, stores the taken message and cancels the one that waited, the run's own commit stores nothing, the Runtime that kept the thread reads it no second time and names the cancelled message in no call, and the next turns of that Runtime and of one that read the thread hold the taken message once and never the cancelled one |
| `TestAnInterruptInTheMiddleOfAReplyKeepsItsFinishedPartEndsTheRequestOnceAndTheNextMessageGoesOn` | `engine_chain_interrupt_test.go` | a reply with a thought and one finished part, stalled inside its second part, is interrupted twice at once: the provider's request is ended, the model request ends once, the message that waited is cancelled once, and the next turn holds the thought, the finished part and one line that says the reply was interrupted |
| `TestAnInterruptAfterTheRuntimeTookAFinishedThoughtAndBeforeItsWordsLeavesNoThoughtInTheHistory` | `engine_chain_interrupt_test.go` | the provider sends two thoughts and holds the words after them. The interrupt is sent once the Runtime has stored the start of the later thought: the Runtime takes a frame only in its order, so that write shows it took the finished thought before it, while the provider's reply is still open. The interrupt leaves no thought and no line about a cut reply in the next turn, by the Runtime that kept the thread and by one that read it |
| `TestAnInterruptDeliveredAgainAfterItsThreadLeftMemoryAndWasReadAgainEndsNoLaterRun` | `engine_chain_interrupt_test.go` | a turn is interrupted; no try to start the next message's run is answered, so its thread leaves the Runtime's memory and is read again under the same binding, and that message's request is refused by the provider with a delay; the test, in Agent Controller's place, delivers the earlier interrupt again under its own input, call and order while the run waits: it is a duplicate, the run asks again after the delay and is answered, and the interrupt was committed once |
| `TestAnInterruptWithSeveralCallsOpenAndAMessageSentAtOnceGivesEveryCallOneResultAndTheMessageIsAnsweredWithTheSameRequestByTheRuntimeThatHeldTheThreadAndByOneThatLoadsIt` | `engine_chain_interrupt_test.go` | an interrupt with three calls declared, two of them open on the machine, and a message sent at once: the two open commands are cancelled at the machine, each of the three calls has one result, and the message asks the model with the same request from the Runtime that held the thread and from one that loads it |
| `TestTwoInterruptsCancelTheMessageThatWaitedBehindAnOpenCallAndKeepTheMailOfAChildAndTheEndOfACommandWhichTheNextRequestReadsOnce` | `engine_chain_interrupt_test.go` | two interrupts in a row with a message and a child's mail waiting behind an open call and the end of a command taken into the turn: the open command is cancelled, the message that waited is cancelled, the mail and the command's end are kept, the model is not asked between the interrupts and the next message, and that message's request reads the end and the mail once each |
| `TestAMessageAnInterruptCancelledIsRefusedAsBehindThatInterruptWhenDeliveredAgainToTheThreadThatHeldItAndToOneReadFromWhatIsStored` | `engine_chain_interrupt_test.go` | an interrupt commits the message its run took and cancels the one that waited; the test, in Agent Controller's place, delivers the committed message, the cancelled one and the interrupt again, first to the thread that held them and then, under the same binding, to the thread read again from what is stored: both answer `duplicate`, `SESSION_INTERRUPT_BARRIER_STALE` not retryable, `duplicate`; no model is asked for the cancelled message and no later history holds it |
| `TestAMessageThatReachesARunBeforeTheRunCommittedItsOwnMessageIsLeftOutOfThatRunAndStartsTheNext` | `engine_chain_run_inputs_test.go` | with a run's commit of its own message held on its way to Agent Controller, a second message is posted and held by the Runtime; after the commit the run asks the model with the first message alone, the second message starts the next run, each run is named after the one message it takes, and the two messages are stored in different runs |
| `TestATurnEndedWithAnErrorBeforeItCommittedItsMessageIsReadAgainAndTheNextMessageStartsARunOfItsOwn` | `engine_chain_run_inputs_test.go` | a Session with a drive has its four reads of the drive's settings lost, so its turn ends with an error before it committed its message, and the answer of the closing that stored that message is held while a second message reaches the Runtime; after the answer the thread is read again, the second message starts a run named after itself that takes it alone, and the model is asked once with both messages |
| `TestAThreadWhoseRuntimeIsKilledWithAModelRequestOpenIsAskedAgainOnceUnderTheIdentityOfTheLoss` | `engine_chain_recovery_test.go` | one Runtime is killed while one Session's request start is stored with its answer held and another Session's request waits at the provider: each is read by the next Runtime as a recovery with its call, named after the lost binding, and answered once, with one provider request for the first and two for the second; the same recovery delivered again is a duplicate that reads nothing, and the killed Runtime's write arriving late is stale |
| `TestAThreadWhoseRuntimeIsKilledDuringItsLastRetryEndsItsTurnWithAnErrorAndIsNotAskedAgain` | `engine_chain_recovery_test.go` | after three failed requests the fourth is open when the Runtime is killed: the repair fails it, writes one `internal error` and `retries_exhausted` and owes no Runtime a recovery, so the next Runtime reads the thread only for the next message, under no recovery; the provider is not asked again, and the next message is answered with the lost one in its history |
| `TestARuntimeKilledWithAnInterruptNotYetCommittedLeavesTheRequestToTheInterruptDeliveredAgain` | `engine_chain_recovery_test.go` | with the interrupt's own request end held before it is written, the Runtime is killed: no retry is counted and no recovery is read, and the interrupt delivered to the next Runtime writes the one request end and ends the run |
| `TestARuntimeKilledAfterAnInterruptWasCommittedAndBeforeItsRunEndedHasTheRunEndedByTheRepair` | `engine_chain_recovery_test.go` | with the run's end held after the interrupt was committed, the Runtime is killed: the repair writes the one `idle` and owes no Runtime a recovery, so the Session rests idle with nothing to deliver; the next Runtime reads the thread only for the next message, under no recovery, and the provider is not asked again |
| `TestARuntimeKilledAfterAReplyWasStoredGetsOnlyTheRunsEndAndARunWithNoRequestOfItsOwnIsAsked` | `engine_chain_recovery_test.go` | a run whose whole reply is stored gets only its `idle` from the next Runtime, while a later run of another Session, whose only stored reply belongs to its earlier run, sends its first request |
| `TestARuntimeToldToStopHandsAThreadThatWaitsToAskAgainToTheNextRuntimeUnderItsHandoff` | `engine_chain_recovery_test.go` | a Runtime told to stop while a thread waits out a provider's delay releases its Session once and ends clean; the next Runtime reads the thread as a recovery under the handoff that the release answered and asks the provider again |
| `TestARuntimeToldToStopThatCannotEndAStepInTimeLeavesItsThreadToTheRepairOfALostRuntime` | `engine_chain_recovery_test.go` | a Runtime with a one-second limit to stop, told to stop while a request waits at the provider, releases nothing and ends with a failure; the next Runtime reads the thread as a recovery named after the lost binding and under no handoff |
| `TestARuntimeThatLostItsSessionToANewProcessHasItsNextWriteAnsweredStaleAndWritesNothingMore` | `engine_chain_stale_lease_test.go` | with its reports held and a request waiting at the provider, a Runtime's process is replaced by a new one of the same Runtime, which recovers the Session and answers; the first process then receives its reply, its one write of it is answered `stale`, it calls nothing more for the Session, the next turn's history holds nothing of it, and told that it is no longer current it ends with a failure |
| `TestTheSameTurnAskedFromOneStoredCheckpointByTheRuntimeThatHeldItsSessionAndByOneThatLoadsItIsTheSameRequestAtEveryBoundary` | `engine_chain_hot_cold_test.go` | after a first turn with an image and a document rests, every table of the database is copied aside as the checkpoint; the same message is then asked twice under the same provider script: by the Runtime that held the Session, with no read of the thread, and, after the Runtime is killed, the other processes stopped and the database returned to the checkpoint, by a new Runtime that reads the thread once and of no recovery. The provider receives the same bytes, Gateway is handed the same request with each attachment a reference where its message holds it, and the read answers the stored first turn as entries and the compared message as its one input, never the committed first message |
| `TestACallAllowedAfterItWaitedIsFollowedByTheSameModelRequestFromTheRuntimeThatHeldItsThreadAndFromOneThatLoadsIt` | `engine_chain_hot_cold_test.go` | every table is kept where a thread waits for the developer's answer to an edit; the answer, the machine's edit and the model request after it happen once with the Runtime that held the thread and once, returned to that point, with a Runtime that loads it, and both requests arrived and are the same byte for byte |
| `TestAMessageWhileACommandRunsInTheBackgroundIsFollowedByTheSameModelRequestFromTheRuntimeThatHeldItsThreadAndFromOneThatLoadsIt` | `engine_chain_hot_cold_test.go` | the same from the point where a turn has ended with its command still running: the next message asks the model the same request from both Runtimes, and the command's end then starts a turn of the Runtime that loaded the thread |
| `TestTheLastEditsOfAReplyAreFollowedByTheSameModelRequestFromTheRuntimeThatHeldItsThreadAndFromOneThatLoadsItWithTheFirstResultStored` | `engine_chain_hot_cold_test.go` | the same from the point where the first of a reply's three calls has its result, the second is at the machine and the third has not started: the two edits run in the model's order from both Runtimes, and the request after them is the same |
| `TestAThreadThatLeftMemoryAfterItsIdleTimeIsReadAgainForItsNextMessageByTheSameRuntimeProcessAndUnderNoRecovery` | `engine_chain_thread_memory_test.go` | with the idle time and the sweep interval the launcher passes on, a thread leaves the memory of its Runtime a second after its turn; the Runtime's process stays the one that ran the turn, no second process registers and the thread is under no recovery, and the next message has the thread read once more and asks the model with both turns |
| `TestAStoredReplyWhoseAnswerIsLostIsWrittenAgainUnderItsOwnIdentityAndStoredOnce` | `engine_chain_lost_answer_test.go` | the write of a reply is stored and its answer lost: the Runtime that holds the thread sends the same write again, it is answered as a duplicate under the same identity, the thread is not read again and the next turn's history holds the reply once |
| `TestAModelRequestThatTheProviderRefusesForTheSessionsOwnKeyEndsTheTurnAfterOneAttemptAndTheNextMessageIsAnswered` | `engine_chain_provider_fault_test.go` | a Session runs on the developer's own provider key from a vault; the provider refuses the key once with 401 and once with 403: each request reaches the provider once, the turn ends with the error that the provider rejected the Session's credential and the Session is idle, and the next message is answered with both refused messages in the model's history once |
| `TestAMessageTheRuntimeAcceptedWhoseAnswerIsStoredOnlyAfterItsThreadWasReadAgainRunsNextWithNoFurtherDelivery` | `engine_chain_lost_answer_test.go` | the Runtime is reached through a relay that holds its answer to the delivery of a message; a lost answer makes the thread leave memory, and its read, answered with that message still `delivering`, is held until the Runtime's answer is stored as `accepted`: the turn that was running ends, the accepted message runs next from one delivery and two reads, and the message after it reads both in its history |
| `TestAThreadWhoseReadAfterALostAnswerFailsOnceIsReadAgainAndEndsItsTurnWithNoFurtherMessage` | `engine_chain_lost_answer_test.go` | a thread is read again after a lost answer and that read is lost before it reaches Agent Controller: the Runtime reads once more by itself (`OK`, `Unavailable`, `OK`) and the turn ends answered with no input sent after the failed read |
| `TestADriveSyncReportAcceptedWhileItsThreadIsReadAgainIsToldToTheModelOnceInTheTurnThatReadIt` | `engine_chain_lost_answer_test.go` | a thread is read again after a lost answer and the read's answer is held after it left the database; a second drive sync report is sent by the machine and accepted by the Runtime during the held read; after the read the turn asks the model with both reports, the later one in the words stored for it, the next turn holds each once, the thread was read twice and every input is committed |
| `TestADriveSyncReportWhoseStoredAnswerIsLostIsReadFromWhatIsStoredAndToldToTheModelOnce` | `engine_chain_lost_answer_test.go` | a computer's drive sync report is stored for the model and the answer of that write is lost: the Runtime sends the same write again and is answered a duplicate that carries no text, reads the thread again from what is stored, and the next model request holds the report once in the stored words; the turn after it holds it once and reads the thread no more |
| `TestOfTwoSessionsOnOneDeliveryPlaceTheWaitingOneGoesBeforeTheLaterWorkOfTheOneThatHeldIt` | `engine_chain_delivery_place_test.go` | Agent Controller is started with one Session allowed to have calls out and the Runtime with room for four. One Session's configuration is changed with the call that carries the change to the Runtime held on its way, the Runtime itself running, and messages of both Sessions, an interrupt and a later message are posted in an order drawn from a fixed seed: the Runtime answers the interrupt accepted and commits it beside the configuration call that is out, and through a whole scan that call stays out and the other Session is given no Runtime. Once the configuration call is let through the waiting Session's message is sent while the first Session's later message is still stored unsent; at rest the configuration is the new one, every input is at its end, each Session's events and the model's history hold each message once, a third Session is served, and no event holds an internal word |
| `TestEngineChainOneGatewayProcessServesItsTwoPartsAndStopsClean` | `engine_chain_gateway_test.go` | one gateway process serves each part at its own address to a Runtime's token only, gives one metrics text, and stops at once while a caller still holds its channels |
| `TestACommandTheModelCallsRunsOnceOnTheUsersComputerInItsSandboxAndItsResultIsTheNextRequestsHistory` | `engine_chain_tool_calls_test.go` | a command the model calls is sent once to the user's machine with the sandbox of the computer's working directory, the machine's report becomes the call's one result, and the next model request holds the call and that result |
| `TestADriveSyncOutcomeOfTheLargestSizeItsMachineMaySendIsToldToTheModelWhateverItsPathsHold` | `engine_chain_tool_calls_test.go` | a command ends with a `drive_sync` outcome of 100 conflicts that is exactly 65,536 bytes as its machine writes it, under three folders of equal length, `R-D`, `R&D` and `<D>`; written again with `&`, `<` and `>` escaped the last two pass the limit: each report is acknowledged, each call gets its result with all 100 conflicts, the model's next request holds that result, every settlement is stored and the thread is read once |
| `TestCallsThatWaitForTheDevelopersAnswerRunOnceWhenAllowedAndGetTheDevelopersWordsWhenDenied` | `engine_chain_tool_calls_test.go` | under `always_ask` the Session rests `requires_action` with no instruction sent; an allowed call runs once and a denied call gets the developer's words as its result, each told to the model |
| `TestCommandsThatKeepRunningAreHeldByTheirNumbersAcrossAColdLoadAndTakeInput` | `engine_chain_background_command_test.go` | commands that outlive their calls get the numbers the model names them by, keep those numbers after their thread left memory and was loaded again, take input by number, and a number no command has is answered `Unknown process id` |
| `TestTheEndOfACommandThatKeptRunningStartsATurnThatReadsItOnce` | `engine_chain_background_command_test.go` | the end of a command that kept running starts a turn of its own whose request holds the end once, also when the machine's connection ended first |
| `TestTheEndOfACommandWhileItsThreadsModelRequestIsOpenIsReadOnceByTheNextRequestOfThatTurn` | `engine_chain_background_command_test.go` | a command ends while the fake provider holds a model request of its thread: that request holds nothing of the end, the Runtime takes the notification and keeps it until the reply, and the same turn asks the model once more with the end after that reply, once |
| `TestACommandThatEndsBeforeItsCallHasAResultIsToldByThatResultAndByNoNotification` | `engine_chain_background_command_test.go` | a command that ends while its call has no result yet is told by that result, and the notification stored for its end is cancelled and starts no turn |
| `TestACallThatMayRunStartsWhileAnEarlierCallOfItsReplyWaitsForTheDevelopersAnswer` | `engine_chain_tool_confirmation_test.go` | of two calls of one reply the one that may run is sent to the machine while the earlier one waits for the developer's answer |
| `TestCallsAllowedWhileTheirReplyStillRunsStartInTheOrderTheirAnswersAreCommitted` | `engine_chain_tool_confirmation_test.go` | a reply that is still open names an edit and then a command, both waiting for the developer's answer; the command is allowed first and the edit is allowed while Agent Controller still holds its answer to the commit of the command's allow: the machine is sent the command first and the edit only after the command has ended, with one read of the thread |
| `TestCallsAllowedWhileNoRuntimeHoldsTheirThreadRunInTheModelsOrderWhenARuntimeLoadsIt` | `engine_chain_tool_confirmation_test.go` | two calls are allowed in the reverse of the model's order while no Runtime holds their thread: the Runtime that loads the thread takes both answers into one run, commits them before a call starts, starts the calls in the model's order from the stored decisions and asks the model once |
| `TestAThreadWith129LargeDenialsIsLoadedWholeByARuntimeInAnswersOfBoundedSizeAndEndsItsTurnWithoutAskingTheModel` | `engine_chain_large_denials_test.go` | 129 calls are each denied with more than 524,000 bytes of words while no Runtime holds their thread, more together than one answer of 64 MiB holds: the Runtime that loads the thread reads it once, in a first answer and continuations that are each within the limit, and every call gets its own denial as its result; the next request would be larger than the Gateway takes, so the one run that takes the 129 answers ends once, with an error and idle, and neither the model nor the Gateway is asked anything |
| `TestADenialAsLargeAsAStoredResultMayBeIsTakenAndWrittenWholeAndOneOfAByteMoreIsRefusedAndChangesNothing` | `engine_chain_denial_bound_test.go` | of three calls that wait for an answer, the first is denied with words, quotes, a backslash, a line break and a URL among them, that bring its stored result to exactly 524,288 bytes: the denial is taken; one byte more for the second is answered `400` with `deny_message is too long; shorten the denial reason` and leaves the calls, the events and the inputs as they were; a short denial of it and one that names a URL are then taken, and the event list and the model's next request hold each denial whole as the result of its call |
| `TestACallThatWaitedWhileItsToolWasDisabledRunsOnceWhenAllowedAndTheNextCallOfTheToolIsRefused` | `engine_chain_tool_confirmation_test.go` | a call that waits keeps the decision it was declared under when its tool is disabled: allowed, it runs once, in memory and after a load, and the model's next call of the tool is answered `tool not available` |
| `TestAnArchiveGivesEachCallThatWaitsOrWasAnsweredAndNotStartedItsResultAndNoMachineAnInstruction` | `engine_chain_tool_confirmation_test.go` | with the Runtime stopped, an archive gives a call that waits, one that was allowed and one that was denied its one result each, and no machine is sent an instruction |
| `TestCallsOfOneReplyThatShareRunTogetherAnEditRunsAloneAndEachCallRunsOnce` | `engine_chain_tool_gates_test.go` | of four calls of one reply the two commands before the edit run together, the edit runs alone after them and the last command after the edit; each call is sent once and the gate's measures show it: the number that run, the number that wait, one observed wait for each call, and a longest wait that grows while two calls wait and nothing at the gate changes and is 0 at the end |
| `TestACallAllowedAfterItsReplyEndedWaitsForTheCallOfThatReplyThatStillRunsWhenEitherIsAnEdit` | `engine_chain_tool_gates_test.go` | a reply names a call that may run and one that waits for the developer's answer, one of them an edit, each way round; the answer comes after the reply's request has ended and while the first call still runs: the allowed call waits at the gate and is sent to the machine only after the first has ended |
| `TestAnInterruptCancelsTheCallThatRunsAndStartsNoCallThatWaitedBehindIt` | `engine_chain_tool_gates_test.go` | an interrupt sends one cancel for the command that runs, gives it an unknown outcome and the edit behind it a result of no effect, and the next turn's command starts at once |
| `TestACallInEachOfItsStatesOutlivesItsRuntimeAndGetsItsOneResult` | `engine_chain_tool_call_loss_test.go` | a call is held in each of its thirteen stored states (by a held call to Agent Controller, a machine that withholds its report, or a machine that keeps or loses the instruction) and its Runtime is killed, told to stop, or killed with an interrupt posted before the next Runtime starts: the stored rows stay as they were, the next Runtime reads the thread and takes the state's one step, the call gets one result and its machine at most one instruction; after the interrupt each state ends with the result its row gives, no step is taken for it and the next turn's history holds it once |
| `TestAReplyCutAfterItsCallWasDeclaredIsAskedAgainWithTheCallsOneResult` | `engine_chain_tool_call_loss_test.go` | a reply is cut after its call was sent to the machine, with the Runtime kept and with the Runtime killed before the cut: the command's own result is stored once, the provider is asked once more, and both Runtimes ask with one history: the call, its result and the line that the reply stopped |
| `TestACommandsInstructionIsDeliveredAgainUnderItsIdentityWhenItsMachinesStreamBrokeAndItsEndIsToldOnce` | `engine_chain_background_command_test.go` | a machine that reported its command running opens its stream again: it is sent the same instruction again, under the same message and payload, the command's end reported after it is told to the thread once and one command is stored |
| `TestACloudComputersFirstCommandAsksForAMachineAndACommandAfterItsLeaseRanOutWakesIt` | `engine_chain_cloud_computer_test.go` | the first command of a cloud computer with no machine waits and asks for a new one through the public instance requests; the claim gives the instance's bootstrap, its connection key once, and the machine that connects with it is sent the command with the open sandbox of a cloud computer; after that machine's lease ran out the next command asks to wake the same instance, and the machine that connects under the new credential runs it |
| `TestACommandWhoseCloudMachineCannotBeProvidedOrStartedIsToldSoAndIsNotRun` | `engine_chain_cloud_computer_test.go` | a claimed request for a new machine and one for a wake are each ended as failed: each waiting call gets its own result, that no machine could be provided or that the machine could not be started, no machine is sent an instruction and the Session shows no error |
| `TestAnInterruptWhileACommandWaitsForItsCloudMachineCancelsItAndTheMachineThatConnectsLaterIsSentNothingOfIt` | `engine_chain_cloud_computer_test.go` | a call that waits for a claimed machine is interrupted: it ends cancelled before it started, and the machine that connects afterwards is sent only the next turn's command |
| `TestAReadOfARunningCommandWaitsAtLeastFiveSecondsAndItsReplyTellsTheModelWhatIsStillUploading` | `engine_chain_background_command_test.go` | a read of a running command that asks to wait a quarter of a second is sent to the machine as a wait of five seconds and one that asks for a minute as a minute; the read's reply that names a file still uploading reaches the model as the output's text with the drive sync lines after it |
| `TestACommandWhoseEndAnInterruptCommitsIsUnknownToTheNextTurnOfTheSameRuntimeAndOfTheNext` | `engine_chain_background_command_test.go` | a command that kept running ends, the run its end starts has taken the notification and an interrupt reaches the Runtime before that run's start is answered, so the interrupt's own commit stores the end: the Runtime reads the thread once more, and the next turn's write to the command's number is answered `Unknown process id 1000` and sends the machine nothing, by the same Runtime and by one started after it |
| `TestAnInterruptCancelsTheCommandThatHasReportedNothingAndLeavesTheCommandThatWasWrittenToRunning` | `engine_chain_background_command_test.go` | a turn that writes to a running command and starts another is interrupted: the machine is sent one cancel, for the command that had reported nothing; both calls get the interrupt's result, the command written to stays running, and its end is told to the thread once |
| `TestOneTurnOfACommandAnEditAndTwoImagesOnAUsersAndACloudComputerGivesTheModelEachResultInItsPlace` | `engine_chain_tool_mix_test.go` | one reply calls a command, an edit and a view of an image on a user's computer and a view on a cloud computer: each machine is sent its tool's input with its computer's working directory and sandbox, and the next request carries each call's result in the reply's order, the long output cut at the default budget, the edit's lines, each image with the drive's conflict lines beside the one that has them; the listed and the streamed tool results are the same, every event of the stream is held to the API file as every listed one is, and the Session shows no error |
| `TestAnImageAToolViewedIsListedAndStreamedAsItsBytesWhileItLivesAndAsExpiredOnceItsLifetimeHasPassed` | `engine_chain_image_expiry_test.go` | the result of an image a tool viewed is listed and streamed with the image's bytes; a second result is held before it is written while both stored images are aged past their lifetime: it is streamed as the text `[image expired]`, and the list then shows both results as that text |
| `TestAMachinesFirstIsolationFailureAndAFirstFailedPreparationAreEachShownOnceAsTheSessionsError` | `engine_chain_tool_errors_test.go` | a machine rejects two commands because it cannot isolate them, and another fails each preparation of its Session for one cause: every call gets its result, and the Session shows the first failure of each kind once as its error |
| `TestCallsRefusedBeforeTheirMachineOrByItGetTheirOwnResultsAndTheSessionShowsNoError` | `engine_chain_tool_errors_test.go` | one reply calls a computer the Session has not, no computer, a cloud computer with escalated permissions, a tool its machine does not provide, a tool the agent disabled, a write larger than the limit and a command its machine rejects: each call is told its own refusal, no machine is asked for and the Session shows no error |
| `TestAModelThatTakesNoImageIsRefusedItsViewOfAnImageAndNoMachineIsAsked` | `engine_chain_tool_errors_test.go` | a model that takes no image input calls the view of an image: the call is denied with the refusal as its result, the machine is sent nothing and the Session shows no error |
| `TestFourSessionsOnOneMachineRunTheirToolsApartAndWhatOneOfThemDoesReachesNoOther` | `engine_chain_session_isolation_test.go` | four Sessions on one machine each start a command that gets the process number 1000; while one waits for the developer's answer and then holds an edit open, the others write to their own process 1000, view their own image and edit; that one's rejected command, interrupt and archive send the machine a cancel and a close for it alone, the others' commands run on and end, each model is asked with nothing of another Session, and each instruction went under its own Session's preparation |
| `TestASessionIsRefusedTheMachineTheComputerAndTheImageOfAnotherWorkspaceAndTheImageOfAnotherSession` | `engine_chain_session_isolation_test.go` | a Session of a second workspace cannot be created on the first workspace's machine and its model's call of the first's computer is refused; a model request handed to the Gateway with another Session's image in place of its own, in the same workspace and in the other, asks the model with the notice that the image is no longer visible, and the next request shows the Session's own image again |
| `TestWithOneDeliveryPlaceAndTwoPlacesOnTheRuntimeAnAnswerAnInterruptAndAWaitingSessionAllGetThroughAndNothingStaysHeld` | `engine_chain_session_isolation_test.go` | with one delivery place and a Runtime that holds two Sessions, a third Session's message waits; the developer's answer to the first and the interrupt of the second go through meanwhile, the archive of the first gives the third its place and its command runs, and after all three are archived no Session is placed, the Runtime holds no thread and the machine was told to close each |
| `TestAChildOfEachKindIsAskedAsItsOwnAgentWithTheTurnsItsCallNamedAndNoToolAboutChildrenAndAListedChildKeepsItsAgentWhenItsRuntimeIsLost` | `engine_chain_sub_agents_test.go` | one reply opens five children: a listed agent, a copy of its parent with its last two turns, one with a `system` and `description` of its own, one with nothing but the two required inputs and one with `fork_turns` `none`; each is asked with its own model, system and prompt, with the turns of its parent its call named and with no tool about children; the Session lists the six threads with each one's agent, each is told as created, `spawn_agent`, `wait_agent` and `list_agents` answer in their own words, the main thread reads each child's final answer once, and the listed child read again by another Runtime process is asked as the same agent |
| `TestAChildThatRunsAsAnEarlierVersionOfTheSessionsAgentIsAskedWithThatVersionsModelAndPromptAndIsListedAsThatVersion` | `engine_chain_sub_agents_test.go` | an agent's second version lists its own first version and itself: the child that runs as the first version is asked with that version's model and system prompt and is listed as version 1, and the child that runs as a copy of the main agent is asked and listed as version 2 |
| `TestATaskNameOfUpTo128CharactersOpensAChildWhateverItsBytesAndOneOf129CharactersIsRefusedToTheModel` | `engine_chain_sub_agents_test.go` | one reply opens children named with 43 Chinese characters (129 bytes), with 128 and with 129: the first two are opened, asked, waited for by their names and stored idle, and the third is refused to the model as `task_name must be 1 to 128 characters long.` and opens nothing |
| `TestAPromptAndAMessageWithSpaceAndNewlinesAtTheirEndsReachTheChildAsTheyWereGiven` | `engine_chain_sub_agents_test.go` | a `spawn_agent` prompt that starts with spaces and ends with newlines, and a `send_message` text of several lines that starts and ends with a newline, are both delivered, and the child's two requests hold each text as it was given |
| `TestChildrenOpenUpToTheLimitAndACallThatCannotTakeEffectIsAnsweredInItsOwnWordsAndWritesNoRow` | `engine_chain_sub_agents_test.go` | a reply that opens five children gets three and two refusals of the limit; a child whose provider refuses its prompt ends `failed`, a wait of no time for a child at work returns while that child's request stays open, a child that calls `spawn_agent` is told that it must solve its task itself, a closed child is reopened and a reopening beyond the limit is refused; a message to a closed child, to a failed one and to nobody, a wait for, an interrupt, a close and a reopening of nobody and an opening under a name in use are each answered in their own words and write no row; the main thread reads one mail for each child's ended run and no request holds the provider's words to the failed child or the key |
| `TestTheCommandsOfNineChildrenAllReachTheMachineWhileTheirParentWaitsForOneOfThemAndEveryCallEnds` | `engine_chain_sub_agent_tools_test.go` | nine children each call two commands in one reply while their parent waits for the first of them: with none ended the machine holds all eighteen, the parent's wait ends with the first child, and each child is asked next with the result of each of its two commands once. It runs twice: the parent's reply is held until the main thread has taken all nine final answers, which its next turn reads together, and until it has taken eight, with the ninth's delivery to the Runtime held until that next turn has ended, which a turn of its own reads; either way the parent reads each of the nine once and the model is asked for nothing else |
| `TestAnEditOfOneChildStartsWhileAnEditOfAnotherChildRuns` | `engine_chain_sub_agent_tools_test.go` | two children each call an edit: with neither ended the machine holds both, so an edit waits only for the calls of its own thread |
| `TestACallOfAChildThatWaitsForTheDeveloperIsOnBothStreamsItsAnswerRunsItForTheChildAndADenialUnderAutoStaysOnTheChildsStream` | `engine_chain_sub_agent_tools_test.go` | a child's call that waits for the developer is shown on the Session's stream with its thread and on the child's stream without it, and the Session rests as needing action only once no thread runs; an answer sent to the Session without a thread runs the call for the child and is shown on both streams, a denial is the call's result on the child's stream, and the main thread is asked last with the child's mail |
| `TestTheEndOfAChildsCommandThatComesBeforeDuringOrAfterItsCloseIsParkedWhileTheChildIsClosedAndReadOnceWhenItIsReopened` | `engine_chain_sub_agent_close_test.go` | a child's command that kept running ends before the child's close, while the close is under way and after it: each end is parked while the child is closed, the closed child leaves memory and its stream shows no event of the close or of the end, and after `resume_agent` the child is asked once more, with the end of its command once |
| `TestMailAndACommandsEndThatReachAChildReopenedBeforeItsRuntimeHeardThatItsCloseIsStoredAreReadOnceWithNoFurtherDelivery` | `engine_chain_sub_agent_close_test.go` | the answer that a child's close is stored is held back from its Runtime while the child is reopened and sent a message and its command ends: the close and the reopening are answered as accepted, the child's thread is read once more, and its next request holds the end of its command and the mail once each |
| `TestAnInterruptOfTheMainThreadEndsItsWaitWithNoEffectAndItsCloseAsAcceptedAndLeavesTheChildItsRowsAndItsOpenRequest` | `engine_chain_sub_agent_interrupt_test.go` | the main thread is interrupted in its wait for a child and then in its close of one; the reply that calls the wait is held until the child's first request has arrived, since a wait for a child that has not started answers at once: the wait ends as without effect and the close as accepted, the child's row and inputs stay as they were, its open request is answered in full and not cut, the Session does not rest while the child runs, and the next requests of the main thread hold each result once |
| `TestAnApprovalGivenBeforeItsOpenChildIsResumedIsTakenByARuntimeThatLoadsTheChildAfterTheResumeAndItsCommandRunsOnce` | `engine_chain_sub_agent_resume_test.go` | a child's command waits for an answer, the developer allows it and the delivery of that approval to the Runtime is held, the parent resumes the open child, and the Runtime is killed and started again: the new Runtime loads the child with the approval before the committed resume row, answers the approval as accepted, and the machine runs the command once |
| `TestAReplyOfThreeCommandsIsReadToItsEndWhileTheFirstRunsAndTheOneThatNeedsReviewIsJudgedOnceTheFirstHasEndedAndIsDeniedWhenTheReviewersProviderFails` | `engine_chain_review_test.go` | the production Runtime reads a reply of three commands to its end while the first runs: the first is declared at once, the reviewer model is asked about the one that needs review only once the first has ended, its provider refuses that request and the command is denied with the words of a review that gave no decision, the machine is sent the two that need none, and the next request holds each call with its result |
| `TestACommandThatNeedsReviewIsJudgedWithTheResultOfTheCommandBeforeItAndRunsWhenTheReviewerAllowsIt` | `engine_chain_review_test.go` | the reviewer model is asked about a command only after the command before it has ended, with that command's call and result in the transcript it is given; allowed, the command reaches the machine, and the request's end is stored after the last call is declared |
| `TestOfTwoCommandsThatNeedReviewTheSecondIsJudgedOnceTheDenialOfTheFirstIsStored` | `engine_chain_review_test.go` | of two commands that need review one review is under way at a time; the first is denied as high risk and its result is the whole denial text around the reviewer's rationale, the second review continues the same conversation and is given the first call with that denial, the denied command never reaches the machine and each call is stored with how it was judged |
| `TestACommandThatNeedsNoReviewStartsBesideAnAllowedOneAndTheNextReviewWaitsForTheResultsOfBoth` | `engine_chain_review_test.go` | a command that needs no review starts beside an allowed one, and the review of the third command waits until both have their results and is given both |
| `TestAReviewThatLastsLongerThanTheStreamsTimeLimitIsNotEndedAndItsCommandRuns` | `engine_chain_review_test.go` | a review whose request is still open at twice the stream's time limit after the reply was read to its end is not ended; allowed then, its command runs |
| `TestAReplyCutAfterACommandThatNeedsReviewKeepsTheReviewAndTheAllowedCommandIsDeclaredBeforeTheRequestEndsAsFailed` | `engine_chain_review_test.go` | the provider's reply is cut inside a second call after a whole command that needs review; the Gateway sends the Runtime the first call whole and then a failure that may be tried again, the review of the first command is kept and answered, the allowed command is declared before the request ends as failed, and the next request holds it once |
| `TestAReplyCutAfterACommandThatNeedsReviewKeepsTheReviewAndTheDeniedCommandIsDeclaredBeforeTheRequestEndsAsFailed` | `engine_chain_review_test.go` | the same cut reply with a review that denies: the denied command and its denial text are declared before the request ends as failed, the machine is sent nothing, and the next request holds the call with its denial once |
| `TestARequestThatTheProviderRefusesForGoodReachesTheRuntimeAsAFailureThatIsNotTriedAgainAndEndsTheThread` | `engine_chain_review_test.go` | a request the provider refuses for good, after a command the reviewer allowed has run, reaches the Runtime through the real Gateway as one failure that is not tried again: the thread stops, the agent's model was asked twice and the reviewer's once, and the Gateway was asked for no further stream of either |
| `TestAReplyThatTheGatewayEndsForGoodBehindManyBlocksWhileItsFirstCommandRunsDeclaresNoCommandAfterTheFirstAndSendsTheMachineNoOther` | `engine_chain_review_test.go` | the production Runtime and the real Gateway: a reply of three commands, 1,040 texts and 18 thoughts is ended by the Gateway with `provider_stream_limit_exceeded` behind 1,075 frames while the first command runs; the thread ends at once with the first command alone declared and its task cancelled at the machine, the command's end afterwards declares no other command, the machine is sent no other, and the model is asked once |
| `TestAReviewThatIsAwaitedIsEndedAtOnceWhenTheGatewayEndsTheReplyForGoodBehindMoreBlocksThanARequestMayHoldAndNoCommandIsDeclared` | `engine_chain_review_test.go` | a reply whose first command is under review, with the reviewer's request arrived and held, goes on to 4,097 blocks: the Gateway sends the 4,096 it may hold and then `provider_stream_limit_exceeded`, the reviewer's request is ended before it is answered, the thread ends, no command is declared, no record of a review is stored and the machine is sent nothing |
| `TestEachAnswerOfTheReviewerDecidesItsCommandAsItsKindSays` | `engine_chain_review_answers_test.go` | each kind of answer in a run of its own: an allow alone and an allow inside a code fence run the command outside the sandbox; a denial with its rationale and a denial alone give the denial text and `high_risk`; words that are no JSON, JSON cut short, JSON of another outcome, an empty answer and a failure of the provider each give the fixed failure text of their kind and `indeterminate`, with no word of the provider in the Session's events, in any stored event or call of its threads, or in the next request to the model; each review writes its one internal record with the fields and defaults of its kind, and the reviewer's request carries the strict answer format of four required fields and the one read-only command, text for text |
| `TestAReviewWithNoAnswerByItsDeadlineIsEndedAtTheProviderAndDeniesItsCommandWhileTheTurnGoesOn` | `engine_chain_review_answers_test.go` | with a deadline of two seconds and a provider that never answers: the reviewer's request is ended at the provider with no answer sent, the command is denied with the deadline's text and `indeterminate`, the record is a `timeout`, and the turn asks the model again |
| `TestAReviewOfSeveralRequestsIsEndedAtTheDeadlineOfTheWholeReview` | `engine_chain_review_answers_test.go` | a review whose first request runs a read-only command on the machine (read-only sandbox, no network, killed at its wait's end) and whose second request is never answered is ended two seconds after the review began, before the second request has lasted that long |
| `TestTheFourthCommandThatNeedsReviewInARunOfThreeDenialsIsDeniedWithNoReviewUntilTheNextRun` | `engine_chain_review_answers_test.go` | in one run an answer that is no JSON, a deadline and a denial count three: the fourth and fifth commands that need review are denied with the limit's text and a record each while the reviewer model is asked nothing, a command that needs no review runs, a message sent meanwhile changes nothing in that run, and the run it starts is reviewed again; the reviewer is given first material after each failure and only what is new after the denial |
| `TestTheDenialsOfARunAreCountedAcrossAKilledRuntime` | `engine_chain_review_recovery_test.go` | the Runtime is killed after two denials of a run while a third review is awaited: the Runtime started again counts the two from what is stored, the next denial is the third, and the command after it is denied with the limit's text while the reviewer model is asked nothing |
| `TestADenialDeclaredBeforeTheRuntimeIsKilledKeepsItsTextAndCountsInTheRun` | `engine_chain_review_recovery_test.go` | the Runtime is killed between the declaration of a third denial and its result: the Runtime started again writes that denial's own text as the call's one result, the denial counts, and the next command that needs review is denied at the limit |
| `TestARecordOfADenialWhoseCallWasNeverDeclaredDoesNotCountInTheRunAndTheCallIsReviewedAgain` | `engine_chain_review_recovery_test.go` | under a limit of one denial, the Runtime is killed after a denial's record is stored and before its call is declared: the record counts nothing, the call asked again is reviewed again and writes a record of its own, and that denial reaches the limit |
| `TestADenialAtTheDeadlineDeclaredBeforeTheRuntimeIsKilledIsWrittenOnceWithTheDeadlinesText` | `engine_chain_review_recovery_test.go` | a review ends at its deadline and the Runtime is killed between the denied call's declaration and its result: the recovered thread writes the deadline's text as the one result, the machine is sent nothing, and the next request holds the call and that result once |
| `TestARuntimeKilledWhileTheReviewersCommandRunsLeavesNothingOpenAndTheCommandIsReviewedAgain` | `engine_chain_review_recovery_test.go` | the Runtime is killed while the reviewer's read-only command runs on the machine: the machine is sent the cancel of that command, the repair closes the reviewer's request and call, the killed review leaves no record, and the command asked again is reviewed, allowed and run with no request, call or review input left open |
| `TestAnInterruptWhileTheRecordOfAnAllowedReviewIsBeingWrittenLeavesTheCommandUndeclaredAndUnrun` | `engine_chain_review_recovery_test.go` | the answer to the write of an allowed review's record is held while the user interrupts and the Runtime answers the interrupt: once the write is answered the command is neither declared nor sent to the machine, the record stands alone and the thread rests |
| `TestAReplyThatTheGatewayEndsForGoodWhileTheRecordOfAnAllowedReviewIsBeingWrittenLeavesTheCommandUndeclaredAndUnrun` | `engine_chain_review_recovery_test.go` | the answer to the write of an allowed review's record is held while the Gateway ends the reply for good: once the write is answered the command is neither declared nor sent to the machine and the thread ends |
| `TestARuntimeToldToStopWaitsForTheReviewItAwaitsAndHandsTheThreadOverWithTheDenialStored` | `engine_chain_review_recovery_test.go` | a Runtime told to stop while a review is awaited does not end the review; the review's denial is stored with its record, the Runtime releases its Session with a handoff and ends clean, and the next Runtime reads the thread under that handoff and asks the model with the denial, without a second review |
| `TestARuntimeToldToStopThatCannotEndAReviewInTimeLeavesItToTheRepairAndTheNextRuntimeHasTheCommandReviewedAgain` | `engine_chain_review_recovery_test.go` | under a drain limit of one second a review that is not answered keeps its step open: the Runtime ends with a failure and no handoff, the reviewer's request is ended at the provider and closed by the repair as `runtime_lost`, and the next Runtime has the command reviewed again, allowed and run |
| `TestTheReviewersCommandRunsReadOnlyOnTheMachineOfTheActionAndNoClientSeesIt` | `engine_chain_reviewer_command_test.go` | the reviewer's own command reaches the machine of the action under review once, read-only, with no network and killed at its wait's end; the reviewer decides with what the machine reported; the Session's event list and its stream hold no event of that command or of the review, and the reviewer's thread holds its call, the result and the record |
| `TestTheReviewersCommandOnAMachineThatIsNotConnectedIsNotSentAndTheReviewerIsToldSo` | `engine_chain_reviewer_command_test.go` | with the machine disconnected the reviewer's command is sent nowhere and its result is `The tool call was not executed: computer offline`; the reviewer decides with that |
| `TestTheReviewersCommandThatWaitsForItsMachinePastTheDeadlineIsNeverRun` | `engine_chain_reviewer_command_test.go` | the machine withholds its report that the Session is prepared until the review has ended at its deadline: the command under review is denied with the deadline's text, the reviewer's call is closed as cancelled before it started, and the late report sends the machine nothing |
| `TestAnInterruptWhileTheReviewersCommandRunsCancelsItAndLeavesTheCommandUnderReviewUndeclared` | `engine_chain_reviewer_command_test.go` | an interrupt while the reviewer's command runs sends the machine its cancel; the command under review is not declared, the review writes no record, the thread rests, and the next turn's command is reviewed from first material |
| `TestAnEscalationOnACloudComputerIsRefusedBeforeAnyReviewAndWakesNoMachine` | `engine_chain_reviewer_command_test.go` | under the `auto` policy an escalation on a cloud computer is refused with the fixed text before any review: no reviewer thread, no reviewer request, no record and no request for a machine |
| `TestTheReviewPolicyFileIsReadAtEachReviewAndAReviewKeepsThePolicyItBeganWith` | `engine_chain_reviewer_command_test.go` | a policy file of 65,536 bytes reaches the provider whole, before a blank line and the guide; a review that began under it keeps it for its second request after the file changed; the next review carries the changed file; a file of 65,537 bytes falls back to the built-in policy with one `WARN` record `reviewer.prompt_file_fallback` of `too_large` |
| `TestAReviewersCommandWhoseDeclarationHasNoKnownAnswerIsLookedUpByItsWriteAfterItsRequestEndedAndHoldsOneResultOnlyWhenItIsStoredAndTheSessionIsHandedOver` | `engine_chain_review_unanswered_test.go` | the declaration of the reviewer's own command is lost three times, before Agent Controller stored it or on the way back: the review fails and denies its command, and after the reviewer's request has ended the same declaration is sent once more; never stored, it is refused and no call exists; stored, the call is closed out by one answered call and holds the one result that it took no effect, also when the first three answers of the closeout are lost; the machine is sent nothing, nothing is left open, and a Runtime told to stop hands the Session over |
| `TestACancelOrASettlementOfAReviewersCommandAtItsMachineOfWhichNoAnswerArrivesIsAskedAgainAndTheMachineIsToldToCancelOnceAndTheCallHoldsOneResult` | `engine_chain_review_unanswered_test.go` | an interrupt while the reviewer's command runs, with the cancel or the settlement of the cleanup lost three times before Agent Controller or on the way back: the call is asked a fourth time and answered, the machine is sent one cancel, the reviewer's call holds one result, nothing is left open and the Session is handed over |
| `TestTheCleanupOfAReviewWhoseSessionWentToANewProcessWritesNothingAfterItsFirstAnswerThatSaysSo` | `engine_chain_review_unanswered_test.go` | the end of the reviewer's request is held while a new process of the Runtime takes the Session and the repair closes the reviewer's request and its stored call: let through, the end is answered that the Session is another's, and the first process sends no lookup of the declaration and no closeout before it ends |
| `TestAReviewWhoseReviewerThreadIsGivenAfterItsDeadlineAsksNoModelAndDeniesItsCommandAndOneWhoseThreadIsGivenInTimeIsAsked` | `engine_chain_review_unanswered_test.go` | under a deadline of two seconds the answer that gives the reviewer thread is held for more than 2.4 seconds: the reviewer model is asked nothing, the command is denied with the deadline's text and one record, the machine is sent nothing and the reviewer thread holds no request; with the answer let through at once the reviewer is asked and its allowed command runs |
| `TestTheFirstReviewOfAChildThatBeginsWhileItsInterruptOrItsCloseIsNotYetGivenToTheRuntimeIsCutByItAndNoThreadEndsOnAFailure` | `engine_chain_review_beside_a_stop_test.go` | the call that makes a child's reviewer thread is held, the main thread interrupts or closes the child and that stop is held on its way to the Runtime: let through, the reviewer thread is made and the reviewer model is asked while the stop is still stored as not given; the stop then cuts the review, the child rests or is closed, and no thread ends terminated or failed, the Session shows no error and Agent Controller records no internal error |
| `TestAReviewThatEndsWhileTheWriteOfABlockOfItsReplyHasNoAnswerEndsItsReplyBeforeThatAnswerAndSettlesWhatTheWriteStoredOnceItArrives` | `engine_chain_review_unanswered_test.go` | the answer to the write of a text, of the start of a thought or of a declared command of the reviewer's reply is held, in nine runs: at the deadline and at an interrupt the provider sees the reviewer's request ended while the write still has no answer; a reply that the Gateway ends for good has ended there too; once the write is answered the request is ended, a stored call is closed out once with the result that it took no effect, the machine is sent nothing and nothing is left open |
| `TestAThreadWhoseIdleWriteHadNoKnownAnswerIsReadAgainOnlyOnceTheCommandOfItsReviewerHoldsItsResult` | `engine_chain_review_owner_test.go` | a reviewer's command is stored while every answer of its declaration is lost, no closeout reaches Agent Controller, and the three answers of the thread's idle write are lost: once the closeouts pass, the thread is read again with the command holding its one result, by two reads in all, and nothing of the review is left open |
| `TestARuntimeToldToStopReleasesItsSessionOnlyOnceTheCommandOfItsReviewerHoldsItsResult` | `engine_chain_review_owner_test.go` | the Runtime is told to stop while no closeout of a reviewer's stored command reaches Agent Controller: it reports that it drains, and when its release of the Session arrives the command holds its one result; the release is one call answered with a handoff and the Runtime ends clean |
| `TestARuntimeToldToStopThatCannotSettleTheCommandOfItsReviewerInItsDrainTimeEndsWithAFailureAndTheRepairSettlesTheCommandOnce` | `engine_chain_review_owner_test.go` | under a drain time of two seconds no closeout of a reviewer's stored command ever reaches Agent Controller: the Runtime told to stop releases nothing, records one drain past its time and ends with a failure; the repair of the lost Runtime leaves the command with one result, and after the Session went on with a second Runtime that is killed, the repair of that one writes nothing more for the reviewer |
| `TestARuntimeToldToStopWhoseReleaseHasNoAnswerEndsWithAFailureAndKeepsTheOneResultOfItsReviewersCommand` | `engine_chain_review_owner_test.go` | the reviewer's command is settled and then no release of the Session reaches Agent Controller: the Runtime told to stop records one handoff as incomplete and no drain past its time and ends with a failure, and the repair of the lost Runtime leaves the command with its one result |
| `TestAnArchivedSessionIsReleasedWithTheCommandOfItsReviewerSettledAndItsPlaceIsTakenByTheNextSession` | `engine_chain_review_owner_test.go` | on a Runtime with one place, a Session whose reviewer's command is stored is archived with the closeout answered before the archive and with every closeout held: when the binding is gone and the Runtime has served `CleanupSession`, the command holds its one result, the next Session takes the place on the same process under a later generation, and the command still holds one result |
| `TestAnArchivedSessionWhoseRuntimeIsLostBeforeItIsReleasedHoldsOneResultOfItsReviewersCommandAndItsPlaceIsTakenByTheNextSession` | `engine_chain_review_owner_test.go` | on a Runtime with one place and an upkeep that does not come round, a Session whose reviewer's command is stored is archived, with the closeout answered before the archive and with every closeout held, and is still bound when its Runtime is killed: once the lost process is retired and the binding is gone, with no `CleanupSession` served, the command holds its one result; the held closeouts are let through, the next Session takes the place on the process that came after, and the command still holds one result |
| `TestAThreadIsKeptInMemoryForTheCleanupOfAReviewBesideItsFirstAloneAndIsDroppedOnceThatCleanupIsAnswered` | `engine_chain_review_owner_test.go` | one reply of a model holds two commands that ask for more, so the second is reviewed beside the first, and each reviewer's own command is stored with every closeout held; the closeout of the first review's command is let through and answered, and a second Session is answered after that: when at most one thread is left in memory it is one thread, the second Session's is read again for its next message, so it was the one dropped, and the command of the review beside the first still has no result; once its closeout is let through no thread is kept, both commands hold a result and nothing of a review is open |
| `TestAChildThatFailsLeavesTheCommandOfItsReviewerWithOneResultAndItsParentToldOnceAndItsSiblingAtWork` | `engine_chain_review_owner_test.go` | a child whose command was reviewed is refused by the provider for good, with the closeout of its reviewer's command answered before and held until after: the child is stored as failed, its parent is told once under the same binding, a sibling at work stays at work and ends its own turn, and when the Runtime told to stop asks to release the Session the reviewer's command holds its one result |
| `TestAThreadWhoseReplyEndsForGoodWhileAWriteOfItsReviewersReplyHasNoAnswerEndsThatReviewAtOnceAndDeclaresAndRecordsNothing` | `engine_chain_review_owner_test.go` | the answer to the write of a text, of a thought or of a command of the reviewer's reply is held while the reply of the reviewed thread ends for good: the reviewer's request is dropped at the provider while that write still has no answer, the thread is terminated having declared no call, no record of a review is written, and a command the write stored holds one result |
| `TestAnInstructionThatTheModelWroteForAnInlineChildReachesItsReviewerAsASpawnInstructionAndAPinnedAgentsAsItsSystemTextBeforeAndAfterTheRuntimeIsLost` | `engine_chain_review_material_test.go` | one text, with a line break and a line shaped as a user's, is the `system` of a pinned Agent and the instruction the model wrote for an inline child: the first reviewer's request of each child and the one on the Runtime that loads it give the text as `agent_system` for the pinned child and as `spawn_instruction` for the inline one, on one line with the break escaped; the request after the load is the first of a new conversation |
| `TestMessagesSentWhileFourThreadsWorkReachEachReviewerOnceBeforeAnyThreadTakesThemAndAreNotGivenAgainOnceTheyAreTaken` | `engine_chain_review_material_test.go` | a main thread and its three children, one a copy with the whole history, one with none and one inline, each have two commands reviewed; messages sent two in one write that no thread has taken stand in the list of messages the transcript does not hold, the ones a thread's history holds stand at their place, and the second request of each holds only the newest message and no line of one given before |
| `TestAnInterruptThatTakesBackAMessageNoThreadTookEndsTheReviewConversationThatHeldItAndTheNextReviewListsTheMessagesBeforeItOnTheRuntimeThatKeptThemAndOnOneThatLoadsThem` | `engine_chain_review_material_test.go` | under a list of 1,000 bytes and three messages of 400 bytes each, a child's first review lists the last two and says that earlier ones are not listed; an interrupt takes back the third, which no thread took; the child's next review is the first of a new conversation and lists the first two with no line of the third, and so does the review on the Runtime that loads the Session |
| `TestAnInterruptOfTheMainThreadOfWhichNoAnswerArrivesEndsEveryReviewConversationKeptFromBeforeItAndTheReviewsAfterItListOnlyTheMessagesThatWereNotTakenBack` | `engine_chain_review_material_test.go` | the same three messages, with the interrupt of the main thread stored by Agent Controller and each of its three answers lost on the way to the Runtime, in four runs: the interrupt is carried by the end of the main thread's request or, while a command of the main thread runs, by the commit of the interrupt, and the child is between two reviews or under one that began before the interrupt; once the main thread was read again, the next review of the child is the first of a new conversation and lists the first two messages only, and so does the review on a Runtime that loads the Session |
| `TestAfterAnInterruptCutTheListOfMessagesNoThreadIsReviewedUntilTheMessagesBeforeItAreReadAndTheReviewThenListsWhatARuntimeThatLoadsTheSessionLists` | `engine_chain_review_material_test.go` | after the interrupt took back the third message, the read of the messages before it is lost once or four times: the reviewer model is asked nothing until a read is answered, and the review then lists the first two messages with no line for earlier ones, as the review on a Runtime that loads the Session does; a message delivered while the read's answer is held is listed third in both |
| `TestMessagesThatACompactionLeftOutOfTheHistoryReachTheReviewerFromTheirStoredRowsOnTheRuntimeThatLoadsTheSessionAndOneTakenBackDoesNot` | `engine_chain_review_material_test.go` | a stored summary of a compaction leaves two messages out of the history, a third was taken back by an interrupt and a fourth follows the summary: the load gives the Runtime the first, second and fourth, and the reviewer's request lists the first two, then the Agent's `system`, the summary as a `checkpoint` and the fourth at its place |
| `TestOfTwoReadsOfTheMessageListThatAreOutTogetherTheReviewOfAChildIsGivenTheMessageDeliveredSinceWhicheverIsAnsweredFirstAndTheNextRuntimeListsTheSame` | `engine_chain_review_list_test.go` | after an interrupt took back the third of three messages of 400 bytes, a fourth message is taken by the main thread; the read of the list by the child is held with Agent Controller's answer that holds the second and the fourth, the read by the main thread is held before it is made, a fifth message is stored in 400 bytes and given to the Runtime, and the main thread's read is then answered with the fourth and the fifth; in two runs, with either read answered first: the whole request of the child's reviewer says that earlier messages are not listed and lists the fourth and the fifth in that order before the child's transcript, with nothing of the third; the main thread's reviewer is given the fifth beside its transcript; after the Runtime is killed the next review of the child, on the Runtime that loads the Session, lists the same two messages; nothing of a review is left open |
| `TestAMessageThatTheBudgetLeavesOutWhileAReadOfTheListIsOutHasTheListReadAgainAndOneThatFitsToTheByteIsKeptAndTheNextRuntimeListsTheSame` | `engine_chain_review_list_test.go` | under a list of 1,000 bytes, the read of the list by the child is held with an answer that holds the first two messages, and a fourth and a fifth message are stored and given to the Runtime, the fifth in 400 bytes; in two runs: a fourth of 600 bytes fits with the fifth to the byte, the held answer is the only read and the reviewer's whole request lists the fourth and the fifth; a fourth of 601 bytes does not fit, the list is read a second time with an answer that holds the fifth alone, and the request lists the fifth alone, with no message from before the fourth; each run then kills the Runtime and the next review, on the Runtime that loads the Session, lists the same |
| `TestAMessageOlderThanTheOneACutReadOfTheListBeginsAtIsNotListedBeforeTheMessageBetweenThemIsGivenToTheRuntimeAndIsListedOnceTheNewestIsTakenBackAsTheNextRuntimeListsIt` | `engine_chain_review_list_test.go` | under a list of 1,000 bytes that owes a read, with the Runtime reached through a relay: three messages of 100, 700 and 400 bytes are stored in that order while the child's read is held before it is made, and the deliveries of the second and the third are held before the Runtime; the read is then answered with the third alone. In two runs the first message is given to the Runtime before that read is answered, or only once it is answered. In both, the child's reviewer is asked a second time while the second message is still not given to the Runtime: its whole request, of two actions, names the third message once and the first and the second not at all. Once all three are given to the Runtime a request of three actions holds the same. An interrupt then takes back the third message alone: the next review is the first of a new conversation, lists the first and the second and says that earlier messages are not listed, and the review on the Runtime that loads the Session lists the same |
| `TestAReadOfTheMessageListThatIsAnsweredWhenTheListOwesNoReadIsNotTakenThoughItsOlderMessageWouldFitBesideTheNewestAndTheNextRuntimeListsTheSame` | `engine_chain_review_list_test.go` | under a list of 1,000 bytes that owes a read, the child's read is held with an answer that holds the second message and a fourth of 400 bytes; a fifth of 700 bytes and a sixth of 400 are stored and given to the Runtime, and the main thread's read is answered with the sixth alone and is taken. The child's answer then arrives while no read is owed: the child's reviewer is asked over the sixth message alone, without the fourth, which would fit beside the sixth and stands before the fifth that does not; the review on the Runtime that loads the Session lists the same |
| `TestAnAllowOfACallThatWaitedForTheDeveloperEndsTheReviewOfTheCommandAfterItAndTheCommandIsReviewedAgainWithThatCallsResult` | `engine_chain_review_beside_test.go` | a reply calls an edit that waits for the developer and then a command that needs review; the review begins with the edit undecided and is awaited; the developer's allow ends that review at the provider with no record, the command is not reviewed again before the edit has ended, and the review after it is the first of a new conversation, holds the edit's result and the developer's answer, and its denial is the one record |
| `TestAMessageOfTheMainThreadToAChildWhoseReviewIsAwaitedIsDeliveredAndTheReviewOfTheRunThatTakesItGivesItAsAnAgentsMessage` | `engine_chain_review_beside_test.go` | the main thread writes to a child whose review is awaited: the message is given to the child's Runtime and the review stays awaited; the review of the child's next run, which takes the message, continues the child's conversation and gives the message as `agent_message`; the child's own `send_message` is refused with the depth limit's text |
| `TestTheFinalAnswerOfAChildToAMainThreadWhoseReviewIsAwaitedIsDeliveredAndTheReviewOfTheRunThatTakesItGivesItAsAnAgentsMessage` | `engine_chain_review_beside_test.go` | a child ends while the main thread's review is awaited: its final answer is given to the main thread's Runtime and the review stays awaited; the review of the main thread's next run gives the final answer as `agent_message` on one line |
| `TestTheDenialsOfAChildsRunAreCountedApartFromItsParents` | `engine_chain_review_beside_test.go` | under a limit of one denial a run, the main thread's second command is denied with no review while its child's first command is still reviewed, and the child's second is denied with no review: two reviewer requests and four records, two of each thread |
| `TestACallToOpenOrToWriteToASubAgentWhoseRuntimeIsLostBeforeTheControllerTookItGetsTheResultThatItTookNoEffectAndIsNotMadeAgain` | `engine_chain_sub_agent_recovery_test.go` | the Runtime is lost while its `spawn_agent` or `send_message` is on its way to Agent Controller: the call gets one result, that it took no effect, the model is told so, the database holds what it held before the call, and no Runtime makes the call again |
| `TestACallThatOpenedOrWroteToASubAgentIsFollowedByTheSameModelRequestFromTheRuntimeThatHeldItsThreadAndFromOneThatLoadsItAndItsEffectIsStoredOnce` | `engine_chain_sub_agent_recovery_test.go` | the Runtime is lost after the effect of its `spawn_agent` or `send_message` was stored and before it heard so: the Runtime that loads the Session asks the model the same request as one that held it, the rows and the Session's events are the same apart from the children set to work again, and the call was made once |
| `TestACloseAcceptedBeforeItsRuntimeIsLostEndsWithTheResultOfItsEndUnderTheRuntimeThatHeldItAndWithTheResultThatItWasAcceptedUnderTheRepairAndEverythingElseIsTheSame` | `engine_chain_sub_agent_recovery_test.go` | a `close_agent` whose control row is stored and whose result is not: under the Runtime that held it the call ends with the result of the close, under the repair after the Runtime's loss with the result that it was accepted, the close stands in the inbox once, and everything else is the same |
| `TestAReopeningAcceptedBeforeItsRuntimeIsLostEndsWithTheResultOfItsEndUnderTheRuntimeThatHeldItAndWithTheResultThatItWasAcceptedUnderTheRepairAndEverythingElseIsTheSame` | `engine_chain_sub_agent_recovery_test.go` | the same for a `resume_agent` whose reopening is stored and whose answer is not given |
| `TestTheLossOfARuntimeAndTheStopOfTheNextWhileOneSubAgentWaitsForItsDeveloperAndTheMainThreadWaitsForOneAtWorkAreFollowedByTheSameModelRequestsAsUnderTheRuntimeThatKeptThem` | `engine_chain_sub_agent_recovery_test.go` | one child waits for its developer and the main thread waits for a child at work when the Runtime is killed, and the next Runtime is told to stop: after the loss the rows and events are those of the point apart from the children set to work again, the stopped Runtime stores the reply of the child at work to its end, asks once to release its binding, is refused because the main thread's wait for that child is out, and ends with a failure, and after the developer's answer the model is asked the same requests as under a Runtime that kept the Session |
| `TestAStormOfMessagesAnswersInterruptsRefusedRequestsAndLostRuntimesLeavesEveryCallWithOneResultAndNothingHeld` | `engine_chain_storm_test.go` | thirteen Sessions (four whose commands that ask for more a reviewer judges: one plain, one that asks its developer before an edit, one that leads sub-agents, one whose reviewer denies everything; four on one machine of their developer, each with its own tool policy; two that lead sub-agents, one of them asking before every call; two on a cloud computer; one that is sent only interrupts) are sent a seeded order of messages, answers, interrupts, an interrupt with a message right after it, two interrupts in a row, refused requests, machine reports in many shapes of output, a machine's stream opened again, cloud machines claimed and then connected or failed, Runtimes killed and stopped, and, each while a review is asked, answers, interrupts, messages taken back by an interrupt, further messages, a machine's stream opened again, a Runtime killed and one stopped, with the reviewers' policy file rewritten in between, while the fake provider's model answers by the same seed with calls on machines, commands that ask for more and all seven tools of sub-agents, and answers each review with an allow, a denial, a verdict in a code fence, JSON cut short, no text, a failure, silence, an answer it holds until the storm releases it, or one or two read-only commands first; when the order is through, what waits is answered, the machines asked for are provided and what runs is ended, and then every call the Sessions and their sub-agents show has one result, every message is shown, no Session and no sub-agent shows an error but that of a turn out of retries, which is taken only after three rescheduled attempts with a failed request right before it and its rest right after it, with one lost Runtime recorded by Agent Controller for that thread and no other internal error recorded, and, for a Session, with a later turn that its model answered, the model recorded no violation, no call reached a machine twice or a machine that is not its Session's, no edit reached a machine while a command of its thread had reported nothing, no Session had more than three sub-agents open, nothing is left stored as open and the Runtime holds no thread; and of the reviews: no command that asked for more reached its machine without an allow recorded for it before, each stored judgement of such a command is its last record's, each answer and each record is about the action its request asked about, no reviewer was asked past its run's limit of denials or under a policy the file did not hold, no review was refused at that limit before the run of the request it names had that many denied calls (whether or not its own call was declared), no review of a call that came after the Runtime had taken an interrupt was given a message that interrupt took back, no client was shown a review, a reviewer's thread or a reviewer's command in a list or a stream, and no reviewer's request or command is left open; over the seeds of one run each result the storm must reach is reached at least once, and the verifier of the reviews, given the storm's facts with two answers or two records of different threads swapped, with an agent's request counted as a reviewer's, with a review refused at the limit of denials placed before every denial of its run and its call left out, or with every stop or every kill of a Runtime left out, names what is wrong, and counts that refusal as it does with its call when only the call is left out |
| `TestTheStormTakesATurnOutOfRetriesOnlyAfterThreeRescheduledAttemptsWithOneLostRuntimeRecordedForItsThreadAndATurnThatWorksAfterIt` | `engine_chain_storm_test.go` | a Session's model fails three times and its Runtime is killed in the last retry: the storm's judge of errors takes what the Session shows and what Agent Controller recorded as one turn out of retries with no turn that worked after it; given the same with an error of another kind, with other words or of another retry status, with two or four rescheduled attempts, with no failed request before the error, with another rest after the error, with no rest after it or with the rest and no error, and given a record of another cause, of another thread, of another Session, no record, two records or a record with no such turn, it names what is wrong each time; once the next message is answered it finds the turn that worked after |
| `TestAConversationLongerThanTheSmallestWindowIsSummarizedFromAShortenedTranscriptWithoutToolsAndTheTurnGoesOnUnderTheSummary` | `engine_chain_compaction_test.go` | at a window of 32,000 tokens the summary request is a transcript with no tools, its older rounds clipped, and the turn goes on under the checkpoint |
| `TestAnAgentsContextWindowIsFixedForEachSessionWhenItStartsAndAnOpenAIModelWithoutOneSummarizesInTheBackgroundAboveItsDefault` | `engine_chain_compaction_test.go` | a Session keeps the window its Agent version had when it started; an OpenAI model with no window summarizes in the background above its default of 258,000 and one given 500,000 does not |
| `TestATrunkReviewerWhoseCompactionOutlastsTheReviewDeadlineFinishesItWhileATemporaryReviewerTakesTheNextCallAndTheCallAfterIsReviewedFromTheCheckpoint` | `engine_chain_compaction_test.go` | a reviewer's compaction outlives the review's deadline, the next call is reviewed beside it, and the one after on the trunk from the checkpoint |
| `TestATrunkReviewerKilledWhileItsSummaryIsOutAfterTheReviewDeadlineHasTheSummaryEndedByTheRepairAndTheNextReviewStartsANewConversation` | `engine_chain_compaction_test.go` | a Runtime killed while a reviewer's summary is out: the repair ends the summary request, queues no recovery for the reviewer, and the next review starts anew |
| `TestAPredefinedChildKeepsTheContextWindowItsAgentHadWhenTheSessionStartedAndASelfCopyKeepsTheParents` | `engine_chain_compaction_test.go` | a listed child compacts at its Agent's window as the Session started, and a copy of the lead at the lead's |
| `TestThreeCompactionsOfAThreadKeptInMemoryAskTheSameRequestsAsTheSameTurnsLoadedAfterEachCompaction` | `engine_chain_compaction_recovery_test.go` | three compactions ask the same requests of a thread kept in memory and of the same turns loaded after each compaction, from one stored checkpoint |
| `TestASummaryStoredBeforeTheRuntimeIsKilledWhileItsSwapIsOnItsWayIsSwappedInByTheNextRuntimeWithoutBeingAskedForAgain` | `engine_chain_compaction_recovery_test.go` | a synchronous and a background summary whose compaction is held when the Runtime is killed are swapped in by the next one and not asked for again |
| `TestABackgroundSummaryStoredBeforeItsThreadLeavesMemoryIsSwappedInOnItsNextLoadAndOneStillRunningIsDroppedUncountedAsTheThreadLeaves` | `engine_chain_compaction_recovery_test.go` | an idle thread leaves memory: its stored summary is swapped in at the next load, and a running one is dropped with nothing stored or counted |
| `TestARuntimeThatLostItsSessionWhileItsCompactionWasHeldIsAnsweredStaleAndSendsNothingMoreWhileTheNewProcessSwapsTheSummaryIn` | `engine_chain_compaction_recovery_test.go` | a process that lost its Session while its compaction was held is answered stale and sends nothing more; the new process swaps the summary in |
| `TestAForkedChildsFirstCompactionCoversItsParentsTurnsOrItsOwnEntriesAndKeepsTheSameRecentContextWhenItsRuntimeIsKilledBeforeTheCommit` | `engine_chain_compaction_recovery_test.go` | a forked child's first compaction covers through a copied parent turn or through its own entry, consumes the copied prefix, and keeps the same recent context when its Runtime is killed before the commit |
| `TestAConversationOfAboutAMegabyteAndAHalfOfMixedScriptTextIsSummarizedInTheBackgroundUnderTheSameRequestAndKeepsALargeCommandResultWhole` | `engine_chain_compaction_payload_test.go` | about 1.5 MB of mixed-script text is summarized in the background under the same segments and tools as the request beside it, and a 100 KB command result stays whole |
| `TestAKeptPartOfExactlySixtyThousandTokensIsSwappedInWholeAndOneOfOneMoreVoidsTheSummaryUncounted` | `engine_chain_compaction_payload_test.go` | a kept part of exactly 60,000 tokens is swapped in whole; one token more voids the summary and counts no failure |
| `TestOldImagesAndDocumentsAreLeftOutOfACompactedConversationWhileTheMessageThatTriggeredItKeepsItsOwnOnce` | `engine_chain_compaction_payload_test.go` | the summary is sent the older media; after it only the triggering message's image and document are sent, once |
| `TestAShortenedTranscriptOfMixedScriptMessagesClipsEachAtWholeCharacters` | `engine_chain_compaction_payload_test.go` | a transcript of mixed-script messages is clipped at whole characters |
| `TestASummaryWithoutTheTemplateWhoseEndIsStoredBeforeTheRuntimeIsKilledIsAskedAgainFromItsFirstStepWithoutTheReminder` | `engine_chain_compaction_crash_test.go` | a summary without the template whose end is stored before the kill is asked again from its first step under a new request, with no reminder |
| `TestARequestRejectedAsTooLongInTheRunThatCompactedEndsTheTurnLikeItsTwinKeptInMemoryAndOnlyALaterRequestOrInputCompactsAgain` | `engine_chain_compaction_crash_test.go` | a request rejected as too long right after a compaction ends the turn, killed before the request or after its end as kept in memory; a later request or input compacts again |
| `TestAFirstInputThatAloneReachesTheCeilingIsNotCompactedLikeItsTwinKeptInMemoryAndTheNextInputCompacts` | `engine_chain_compaction_crash_test.go` | a first input alone at the ceiling is not compacted, killed while its request is open, after its end is stored or with that end's answer lost; the next input compacts |
| `TestASummaryRequestToldToWaitIsSentAgainOnlyAfterItsDelayByTheRuntimeThatLoadsItsThreadAndAsksWhatItsTwinAsks` | `engine_chain_compaction_crash_test.go` | a summary request answered 429 is sent again not before its delay, by the Runtime that loads the thread, with its twin's transcript |
| `TestASummaryRequestToldToWaitIsCountedOnlyAgainstTheCompactionBudgetAlsoByTheRuntimeThatLoadsItsThread` | `engine_chain_compaction_crash_test.go` | a summary request answered 429 is counted against the compaction budget alone, also after a cold load |
| `TestAnInputAcceptedAfterACompactionFailedForGoodWasCheckedStartsTheNextRunWithASummaryAlsoOnTheRuntimeThatLoadsTheThread` | `engine_chain_compaction_crash_test.go` | an input accepted after the due check of a compaction that fails for good waits in no run and starts the next run with a summary, also after a kill |
| `TestASecondBackgroundFailureWhoseRecordIsHeldIsCountedOnceAndStopsBackgroundSummariesOnlyWhereTheControllerCommittedIt` | `engine_chain_compaction_crash_test.go` | the record of a second background failure, held before or after the controller commits it, kept in memory or killed, is counted once |
| `TestABackgroundSummaryWhoseStoreIsUnansweredIsStoredBeforeTheNextRequestByTheThreadKeptInMemoryOrTheOneLoadedAfterTheRuntimeIsKilled` | `engine_chain_compaction_cut_test.go` | a background summary whose store goes unanswered is stored before the next request, kept in memory or loaded after a kill; one never stored counts no failure |
| `TestABackgroundSummaryVoidedForItsKeptPartWhileTheRuntimeIsKilledIsVoidedOnceAndCountsNoFailure` | `engine_chain_compaction_cut_test.go` | a void for the kept part, committed or not when the Runtime is killed, is voided once and counts no failure |
| `TestAnInterruptWhileASynchronousSummaryIsOutEndsTheTurnWithoutACompactionAndTheNextInputCompacts` | `engine_chain_compaction_cut_test.go` | an interrupt while a synchronous summary is out ends the turn with no compaction; the next input compacts |
| `TestASessionDeletedWithAStoredSummaryKeepsItUnreadAndGetsNoFurtherWriteFromTheRuntimeWhileARunningOneIsNotDeleted` | `engine_chain_compaction_cut_test.go` | a Session deleted with a stored summary keeps the row unread and gets no further write; a Session whose summary waits for its compaction is not deleted |

## A test that talks to a model

A test that sends a message to a Runtime needs a model's reply: the Runtime
runs the turn. `provider := c.withModel()`, called after `c.init()` and before
`c.start()`, starts the [fake provider](fakeprovider/README.md) on two ports
of the test's block, stores a platform key for it and gives the launcher a bin
directory of the test's own: the real `tetral-server`, `tetral-entry`,
`tetral-agent-controller` and `tetral-agent-runtime`, and a `gateway.js` built
for the test from the production entry, whose provider requests go to the fake
provider. `newConversation(t)` is the same with one workspace and one agent
made. `c.createAgent` makes an agent of the model the key is for.

The test says what each request is answered (`provider.answers(id, text, reply)`
for a request that holds `text`, `provider.holds(…)` for one kept until
`provider.release(id)`, `provider.expect(…)` for every other script: a reply
that calls a tool holds `callOf(tool, arguments)`, and
`PauseAfterToolCalls` keeps it open after the call until `provider.release(id)`
or `provider.cut(id)`), waits for
a request (`provider.reached(id, "arrived" | "finished" | "disconnected", limit)`)
and reads what the model was asked (`arrival.asked(t)`: the system segments,
the offered tools and the history, one line for each block, a tool call and
its result among them). A request no expectation matches,
or an expectation no request met, fails the test. `c.awaitTranscript(key,
session, limit, lines…)` waits for the Session's events and compares them all;
`c.awaitAnswered(key, session, message, reply, …)` does so for turns that were
each answered once.

The Gateway gives a provider 30 seconds to its first byte, so a held request is
released, or its caller ended, before that; a request held longer fails as a
provider's timeout would and is asked again.

A test of many turns tells the fake provider a model instead of scripting each
request: see "The model" in the [fake provider](fakeprovider/README.md). The
storm does so. It always runs its own two seeds, the second of which once
lost a Runtime in the last retry of a turn, and after them each seed
`TETRAL_CHAOS_SEED` holds, whole numbers set apart by commas or spaces, each
as a subtest with a chain of its own, the seeds side by side. A run of fewer than three seeds draws
the missing one from the clock, so a run that is given no seed holds one
nobody chose, and logs it:

```bash
TETRAL_CHAOS_SEED=918273645,7 go test ./integration -count=1 -timeout 15m -v \
  -run 'TestAStormOfMessagesAnswersInterruptsRefusedRequestsAndLostRuntimesLeavesEveryCallWithOneResultAndNothingHeld'
```

Every seed must end with no rule broken and nothing left. A seed that fails
still has what it reached counted and logged with the seeds of the run; the
counts over all seeds and the verifier of the reviews are then not judged.
A turn that ran out of retries is logged with all its thread shows, and a
Session left at such a turn is sent one more message before the storm rests.
The results the storm must reach are counted over all seeds of the run, and
one that no seed reached fails the run: a call sent to a machine, a reply of the model with
calls and one that finishes a turn, an answer taken, an interrupt, a Runtime
killed and one stopped, a refused request, a Session read from what is
stored, a cloud machine claimed, one made ready and one failed, a call sent
to a cloud machine, a call of each of the seven tools of sub-agents, an answer
taken for a call of a sub-agent, a message sent right after an interrupt and
two interrupts in a row. These count the Sessions' own traffic only: a
reviewer's request at the model and a reviewer's command at a machine are in
none of them.

Fifteen more are of reviews, and each is counted only where the stored rows,
the Runtime's request to the Gateway, the request at the provider and what the
machine received agree about one review of one call:

| Counted | When |
| --- | --- |
| `reviews allowed` | the provider answered an allow, the allow is recorded, the call is stored as allowed by its review |
| `reviews denied (high_risk)` | the provider answered a denial, a denial of high risk is recorded, the call is stored as denied and reached no machine |
| `reviews timed out` | a timeout is recorded, the provider had answered nothing and was left by its asker, and the Gateway reported no timeout of its own |
| `reviews parse-failed` | the provider answered JSON cut short and a parse failure is recorded |
| `reviews provider-failed` | the provider answered a failure, the request is stored as failed by its provider before the review's deadline, and the record says the verdict is unavailable |
| `reviewer read-only exec calls` | a reviewer's command reached the machine of the call read-only and the reviewer's next request holds one command more |
| `reviewer calls cancelled` | the machine received a cancel for a reviewer's command it had not answered |
| `reviews invalidated by hot approval` | a review ended with no record while an answer to another call of its thread was taken, and the same call was reviewed again |
| `reviews aborted by interrupt` | a review ended with no record while an interrupt was taken, and its command reached no machine |
| `reviews with concurrent parent-child mail` | while a review was asked, its thread sent or was sent a message of a main thread to its child, or a child's final answer to its main thread; both kinds must occur |
| `reviews after cancelled user message` | the first review of a thread whose call came in a reply the model was asked for after the Runtime had taken the interrupt that took a message back; its reviewer was given none of that message |
| `turn breaker trips` | a review was refused at the limit of denials with no request to its reviewer, after three denied calls of its run |
| `policy file hot reloads` | a review was asked under a policy the storm wrote while it ran, and under that one policy to its end |
| `reviews across Runtime SIGKILL` | a reviewer's request was open when a Runtime was killed, and is ended with its call holding one result |
| `reviews across Runtime SIGTERM` | the same for a Runtime that was stopped |

The reviews have a deadline of 2.5 seconds in the storm, far below the
Gateway's 30 seconds to a first byte, so a silent reviewer is a timeout of the
review and never of the transport; the storm counts the Gateway's own timeouts
apart.

Its Runtime has a place for each of its Sessions: a Session that rests keeps
its place until Agent Controller's idle release, and a Session without a
place would wait for longer than the storm runs.

Its machines answer every input they are sent: one for a command that runs
within that command's case, and one that comes after the command ended or was
cancelled as a CLI does, with `stdin_closed` for a write and
`result_unavailable` for a read.

A Session whose every message an interrupt cancelled before any turn began
shows no status event; the storm takes it as at rest when all its messages
are stored as cancelled and nothing is owed.

It logs its trace whether it passes or fails: each step with its target, each
instruction in the order a machine received it, where the Sessions and the
machines stood when a Runtime was lost, and at the end how often each kind of
step happened, what was reached and what the model decided for each Session's
requests, thread by thread, in the order they arrived, with the requests it
limited or cut. A seed that fails is kept: add it as a test of its own beside
the storm.

A request a test means to be refused goes through
`c.callMeantToBeRefused(…)`: the developer client then accepts a body outside
the API file and fails the test if the request is not refused.

A test that needs a call between the Runtime and Agent Controller or the
gateway held, lost or read calls `newRelayedConversation(t)`: the launcher
starts the three other processes, and the test starts the real Runtime behind
two relays (`v.controller`, `v.gateway`). `relay.hold(method, beforeTheCall |
beforeItsAnswer, matches)` keeps the first such call until the test releases or
loses it, and `relay.callsOf(method)` returns each call's request, answers and
status, decoded with `decoded(t, bytes, &message)`.
`relay.callsNaming(text)` lists the calls whose request holds a text.
`relay.holdEvery(method, matches)` keeps every such call, also the ones a
later Runtime sends, until the test releases the hold.

A test that needs a call from Agent Controller to the Runtime held calls
`v.reachTheRuntimeThroughARelay()`: a third relay stands before the Runtime,
the Runtime is started again, and the address in its registration is replaced
on the way by that relay's, so Agent Controller reaches the Runtime through
it while the Runtime itself runs.

`v.runtime.signal(…)` and `v.runtime.awaitExit(limit)` end that Runtime and
`v.startRuntime()` starts it again behind the same relays; `v.restartRuntime()`
does both, and `v.killRuntime()` ends it with no chance to stop. `c.deliveryTo(address)` is a client of the Runtime's own service
under Agent Controller's role, for a test that delivers a command late or
twice in Agent Controller's place.

A test that needs a user's machine calls `c.connectMachine(key, name)`: it
registers an instance and connects it with the protocol client of
`enginetest`, which reports each Session it is asked to prepare, close or
apply drives for. `machine.reportDriveSync(session, messageID, outcome)` sends
a drive sync report under the binding the machine was prepared with. The
machine declares the three tools it runs and both controls;
`machine.nextTool(limit)` gives the next tool instruction it was sent, with
its payload, `machine.ends(instruction, exitCode, stdout, stderr)` reports a
command that ended as the real CLI does, and `machine.wasSentNoOtherTool()`
fails when a further instruction arrived. A command that outlives its call
is played step by step against its behaviour case: `machine.plays(caseName,
instruction)` starts the case with the `tool.execute` the machine was sent,
`command.keepsRunning(stdout)` sends its running report,
`command.answers(control, status, stdout, more, fault)` takes a `tool.stdin`
and sends its reply, and `command.ends(seq, exitCode, stdout)` sends its
terminal report and ends the case, and `command.isCancelled(control, seq)`
takes a `tool.cancel`, sends its reply and the cancelled command's terminal
report. `c.awaitAtTheGates(running, waiting)` waits until the Runtime's gates
hold that many running and waiting calls. `machine.nextTools(count, limit)` gives the
instructions of calls that run side by side, and `theOne` picks one of them
by what it is. `c.awaitNoThreadInMemory()` waits until the Runtime's
`runtime_active_threads` is zero and `c.contextLoads()` counts the loads that
Agent Controller served, so a test proves that a turn began with a thread
loaded again. `c.createAgentWithTools(key, name,
policy)` makes an agent with the built-in tools under one permission policy,
and `c.createSessionOn(key, agent, computers…)` a Session on those computers.
`c.toolUses(key, session)` lists the Session's tool calls in order,
`c.answerCall(key, session, toolUse, result, denyMessage)` sends the
developer's answer to a call that waits, and `c.callsThatWait(key, session)`
gives the calls the Session's last idle state waits for. `toolset(policy,
tools)` builds the built-in toolset with one policy and the settings of single
tools, and `c.createAgentWithToolset(key, name, toolset)` an agent with it.
`c.allow(key, session, toolUse)` allows a call, `c.callRows(session,
toolUses)` reads each call's stored state, decision and whether it has a
result, `machine.isSent(instruction, toolUse, input)` holds an instruction to
the call, the input and the sandbox of a user computer's working directory,
and `machine.edits(instruction)` reports an edit as the real CLI does.
`machine.withholdsPreparation()` keeps the machine's reports of prepared
Sessions back until `machine.prepares()`, `machine.disconnects()` ends its
connection at once, and `c.callState(session, toolUse)` reads one call's
stored rows in one line: the call, its machine row, its instructions and its
command. `machine.resumesItsStream()` closes the machine's stream and opens it
again as the same connection.

A test that needs a cloud computer's machine plays the service that provides
machines through the public API: `c.awaitInstanceRequest(key)` gives the one
request that waits, `c.claim(key, request, worker)` claims it and returns the
instance's bootstrap, `c.connectMachineAs(name, instance, credential,
connectionKey)` connects a machine under it, `c.endInstanceRequest(key,
request, "fail")` ends a claimed request, and `machine.losesItsLease()` closes
the machine's stream, moves the stored end of its connection's lease into the
past and waits until Agent Controller's upkeep has ended the connection; a
test that calls it starts its processes with `upkeepRunsEverySecond`.

`c.connectMachineThatRuns(key, name, tools…)` connects a machine whose CLI
provides only the named tools. `machine.failsPreparations(code, message)`
makes the machine report each preparation as failed, and
`machine.failedPreparations()` counts those reports;
`machine.cannotIsolate(instruction, message)` rejects a command as the CLI
does when it cannot provide its isolation. `machine.views(instruction, image,
driveSync)` reports the image a `view_image` read, and `picture(t, shade)`
makes one. `c.follow(key, session)` opens the Session's event stream, which
gives the events after it was opened, and `followed.await(kind, count)` waits
for that many events of a kind.

`machine.closedSessions()` lists the Sessions the machine was told to close.
A `sharedMachine` keeps every tool instruction a machine was sent:
`shared.next(count)` takes the next ones, `shared.theOneOf(sent, session,
kind)` picks one Session's, and `shared.sentTo(session)` lists what went to a
Session and marks an instruction that went under another Session's
preparation. `c.attachmentOf(session)` reads a Session's stored attachment,
and an `attachmentSwap` given to `relay.rewrite` hands the Gateway a model
request that names another attachment in its place.

The paths no test drives yet, and the check that would prove each, are listed
in [Agent Controller's README](../services/agent-controller/README.md#paths-not-yet-proven).

## A test that reads every command sent to the Runtime

A test that needs every command Agent Controller sends, byte for byte, puts a
relay in front of the real Runtime (`toRuntime := v.reachTheRuntimeThroughARelay()`)
and gives the relay a door (`toRuntime.passesWhenOpened("AcceptInput", door)`):
the door is asked for each command and the command waits at it until the
channel it returned is closed, so a command sent again after Agent
Controller's own time limit waits at the same door. The test reads the
command where it waits, opens the door, reads the loads and pages the Runtime
then asks Agent Controller for from `v.controller`, and waits until the turn
that takes the message rests idle before it opens the next. All four
processes are the real ones.

The two tests above that pin vectors write files under
`services/agent-runtime/testdata`, which the Runtime's tests read
([their README](../services/agent-runtime/testdata/README.md)). They compare
their output with the file; `TETRAL_UPDATE_VECTORS=1` rewrites it, and the
Runtime's readers are run after a rewrite:

```bash
cd services/agent-runtime
cargo test --locked -p tetral-runtime-testkit --test thread_level --test session_level
```

`go test ./integration` with no `-run` ends with a check that every vector in
`testdata/pinned-vectors.json` was written by the test it names.

## The fixture

`engine_chain_fixture_test.go` holds it; `engine_chain_runtime_loss_test.go`
and `engine_chain_runtime_placement_test.go` add the helpers for Runtimes and
rows.

| What a test does | With |
| --- | --- |
| a system of its own: home, database, ports | `c := newEngineChain(t)`; it is stopped when the test ends |
| the launcher's commands | `c.init()`, `c.start()`, `c.stop()`, `c.run("provider-key", "add", …)` |
| a workspace and its API key | `key := c.createWorkspace("name")` |
| a call on the public address | `c.call(method, path, apiKey(key), body)` returns the status, the headers and the body; `c.createAgent`, `c.createSession`, `c.sendMessage` are the common ones. With `c.developer = enginetest.NewDeveloper(t)` set after `newEngineChain`, each request and answer is held to the OpenAPI file |
| wait for a state | `c.eventually("what is awaited", limit, func() (bool, string) {…})`; the string is what the failure prints |
| read the rows | `c.admin`, a connection that sees every workspace (`c.admin.QueryRow(…)`); `c.inputs(session)`, `c.binding(session)`, `c.rowsOf(session)` |
| read a process's records | `c.logRecords("agent-controller")`, one map for each JSON line of `logs/<name>.log` |
| kill or find a process | `c.kill("runtime-1")`, `c.pid("entry")` |
| more Runtimes, or none | `c.writeRuntime(id, grpcOffset, httpOffset, capacity)` before `start`; `c.removeRuntime("runtime-1")`; `c.startRuntime(…)` starts one by hand so that the test owns its process |
| call `runtimeapi` as a Runtime would | `c.runtimeAPIAs("runtime-1")` with `c.scopeOf(session, binding)` |
| run beside other tests | `besideOtherTests(t)` as the test's first line: the tests that hold it run side by side, at most two for each core of the host and no more than the database's connection limit carries at 25 connections a test, after the tests that do not; a test whose two writes are sent at the same time asserts no order between them |
| a setting of a process | `c.env = append(c.env, "NAME=value")` before `c.start()`, for the settings the launcher passes on ([its README](../internal/launcher/README.md#commands)) |
| an Agent Controller of the test's own, beside the first or after it ended | `c.startController(grpcOffset, httpOffset, settings…)` returns its PID |
| the commands a Runtime served, in order | `c.awaitServed("runtime-1", want)` waits until the log holds as many and compares them all; `c.runtimeCalls("runtime-1")` reads them once. Both need `TETRAL_LOG_LEVEL=debug` |

When a launcher command fails, the failure prints the command's output and the
last lines of each process's log. When a test fails, it prints the last
warnings and errors each process recorded.

## Add a test

A new path gets a file `engine_chain_<name>_test.go` in this package. It acts
through the public address and then reads the rows:

```go
package integration

import (
	"testing"
	"time"
)

func TestEngineChainAMessageIsAcceptedOnce(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	c.sendMessage(key, session, "a long task")
	c.eventually("the message accepted once", time.Minute, func() (bool, string) {
		state := c.inputs(session)
		return state == "inbox=accepted owed=0 errors=0 messages=1", state
	})
}
```

This one passes as it stands: the Runtime accepts the message. A test of a
path the Runtime does not serve yet reads further rows the same way.

Rules that keep these tests worth having:

1. **Through the public address and the rows.** A test sends what a developer
   sends and reads what the database holds. It does not call a package's
   function to put the system into a state, and it does not assert on a text
   meant for a person.
2. **One path, named by what it proves.** The name is a sentence; the test
   fails for one reason.
3. **Real processes.** Nothing is replaced by a double. A fault is made the
   way it happens: a process is killed, stopped or started again. Where the
   order of Agent Controller's work must be exact, the test ends the real
   Agent Controller, stores the work through the public address and starts
   one again (`c.startController`).
4. **Wait for a state, never for a time.** `c.eventually` with a limit; no
   sleep. An answer on the wire, the row's commit and a process's log record
   are three moments: wait until every row and every record the path must
   leave is there, then compare the whole sequence.
5. **When the path was in the table of unproven paths**, remove its line from
   `services/agent-controller/delivery/paths-not-yet-proven.json` in the same
   change; `static/delivery_paths_not_yet_proven_test.go` fails until the
   table and the Runtime agree.

No unit test is asked for beside it. A rule that a whole-system test cannot
reach (a rule of the repository's layout, a table that must match a list) goes
to `static/`.
