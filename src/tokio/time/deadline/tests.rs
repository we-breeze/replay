use super::*;
use std::future::{pending, ready};

#[::tokio::test(start_paused = true)]
async fn tokio_deadline_obeys_its_original_instant_and_shorter_limits() {
    let start = Instant::now();
    let at = start + Duration::from_secs(5);
    let deadline = Deadline::until("lease", None, at);
    let short = start + Duration::from_secs(2);
    assert_eq!(deadline.instant(), at);
    assert_eq!(deadline.remaining(short), Some(Duration::from_secs(2)));
    assert_eq!(deadline.timeout_at(short, ready(42)).await.unwrap(), 42);
    assert!(matches!(
        deadline.timeout_at(short, pending::<()>()).await,
        Err(DeadlineError::Elapsed)
    ));
    assert!(deadline.expired(short));
    assert!(!deadline.expired(at));
    let later = at + Duration::from_secs(30);
    assert!(matches!(
        deadline.timeout_at(later, pending::<()>()).await,
        Err(DeadlineError::Elapsed)
    ));
    assert_eq!(Instant::now(), at);
    assert!(deadline.expired(later));
}

#[cfg(not(brz_replay_timer))]
#[::tokio::test(start_paused = true)]
async fn named_streams_in_an_ordinary_build_use_tokio() {
    let at = Instant::now() + Duration::from_secs(1);
    let deadline = Deadline::until("lease", Some("named"), at);
    assert!(matches!(
        deadline.timeout_at(at, pending::<()>()).await,
        Err(DeadlineError::Elapsed)
    ));
    assert_eq!(Instant::now(), at);
}

#[cfg(all(brz_replay_timer, unix))]
mod replay {
    use super::*;
    use crate::tokio::time::tests::socket;
    use crate::wire::{self, End, Outcome, Registration};
    use ::tokio::{
        io::BufReader,
        net::{UnixListener, UnixStream},
    };
    use std::path::Path;

    fn deadline(path: &Path, site: &'static str, stream: &str, at: Instant) -> Deadline {
        Deadline {
            at,
            controlled: Some(controlled::Wait::start(path, site, stream, at)),
        }
    }

    async fn accept(listener: &UnixListener) -> (Registration, BufReader<UnixStream>) {
        let mut stream = BufReader::new(listener.accept().await.unwrap().0);
        let registration = wire::read_frame(&mut stream).await.unwrap();
        (registration, stream)
    }

    #[::tokio::test(start_paused = true)]
    async fn one_registration_protects_multiple_operations_until_controller_wakes() {
        let (_dir, path, listener) = socket();
        let start = Instant::now();
        let at = start + Duration::from_secs(5);
        let deadline = deadline(&path, "shared", "key", at);
        let (reg, mut stream) = accept(&listener).await;
        assert_eq!(
            (reg.case_id.as_str(), reg.site.as_str(), reg.stream.as_str()),
            ("session", "shared", "key")
        );
        assert_eq!((reg.occurrence, reg.consumed_through), (1, 0));
        assert_eq!(reg.delay_micros, Some(5_000_000));

        // A caller can use an earlier transport limit without cancelling the lease.
        let earlier = start + Duration::from_secs(1);
        assert!(matches!(
            deadline.timeout_at(earlier, pending::<()>()).await,
            Err(DeadlineError::Elapsed)
        ));
        assert!(deadline.expired(earlier));
        ::tokio::time::advance(Duration::from_secs(10)).await;
        assert!(Instant::now() > at);
        assert!(!deadline.expired(at));
        assert_eq!(deadline.remaining(at), None);
        assert_eq!(deadline.timeout_at(at, ready(43)).await.unwrap(), 43);

        let engine = async {
            wire::write_frame(stream.get_mut(), &Outcome::Wake)
                .await
                .unwrap();
            assert_eq!(
                wire::read_frame::<End>(&mut stream).await.unwrap(),
                End::End
            );
        };
        let ((), a, b) = ::tokio::join!(
            engine,
            deadline.timeout_at(at, pending::<()>()),
            deadline.timeout_at(at, pending::<()>()),
        );
        assert!(matches!(
            (a, b),
            (Err(DeadlineError::Elapsed), Err(DeadlineError::Elapsed))
        ));
        assert!(deadline.expired(at));
        assert_eq!(deadline.remaining(at), Some(Duration::ZERO));
        assert!(matches!(
            deadline.timeout_at(at, ready(1)).await,
            Err(DeadlineError::Elapsed)
        ));
    }

    #[::tokio::test(start_paused = true)]
    async fn both_cancel_and_drop_close_registration_before_wake_and_keep_counts() {
        let (_dir, path, listener) = socket();
        let at = Instant::now() + Duration::from_secs(5);
        for (site, name, occurrence, cancel) in [
            ("cancel", "first", 1, true),
            ("cancel", "first", 2, false),
            ("cancel", "second", 1, true),
            ("other", "first", 1, false),
        ] {
            let mut deadline = deadline(&path, site, name, at);
            let (reg, mut stream) = accept(&listener).await;
            assert_eq!(reg.occurrence, occurrence);
            if cancel {
                deadline.cancel();
                assert_eq!(deadline.remaining(at), Some(Duration::from_secs(5)));
            }
            drop(deadline);
            let closed = wire::read_frame::<End>(&mut stream).await.unwrap_err();
            assert_eq!(closed.kind(), io::ErrorKind::UnexpectedEof);
        }
    }

    #[::tokio::test(start_paused = true)]
    async fn dropping_one_operation_keeps_registration_and_its_controller_error() {
        let (_dir, path, listener) = socket();
        let at = Instant::now() + Duration::from_secs(5);
        let deadline = deadline(&path, "invalid", "abc\n", at);
        let (reg, mut stream) = accept(&listener).await;
        assert_eq!(
            reg.stream,
            "sha256:edeaaff3f1774ad2888673770c6d64097e391bc362d7d6fb34982ddf0efd18cb"
        );

        ::tokio::select! {
            biased;
            result = deadline.timeout_at(at, pending::<()>()) => panic!("{result:?}"),
            () = ::tokio::task::yield_now() => {},
        }
        wire::write_frame(
            stream.get_mut(),
            &Outcome::Error {
                message: "case ended".into(),
            },
        )
        .await
        .unwrap();
        for _ in 0..2 {
            match deadline.timeout_at(at, pending::<()>()).await {
                Err(DeadlineError::Control(error)) => assert_eq!(error.to_string(), "case ended"),
                other => panic!("expected controller failure, got {other:?}"),
            }
        }
        assert!(deadline.expired(at));
    }
}
