#include "pgduckdb/utility/signal_guard.hpp"

#include <stdexcept>

namespace pgduckdb {

ThreadSignalBlockGuard::ThreadSignalBlockGuard() : _blocked(false), _saved_set() {
	sigset_t new_set;
	// Can't fail for a valid set. On macOS it is a macro that always returns 0.
	(void)sigfillset(&new_set);

	const int err = pthread_sigmask(SIG_BLOCK, &new_set, &_saved_set);
	if (err != 0) {
		throw std::runtime_error("pthread_sigmask(SIG_BLOCK) failed");
	}

	_blocked = true;
}

ThreadSignalBlockGuard::~ThreadSignalBlockGuard() {
	unblock();
}

void
ThreadSignalBlockGuard::unblock() {
	if (!_blocked) {
		return;
	}

	const int err = pthread_sigmask(SIG_SETMASK, &_saved_set, /*old_set*/ nullptr);
	if (err != 0) {
		throw std::runtime_error("pthread_sigmask(SIG_SETMASK) failed");
	}

	_blocked = false;
}

} // namespace pgduckdb
