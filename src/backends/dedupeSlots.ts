import type { DedupeScope, Job } from '../types'

/** Check the pending slot and any active run that cannot have a follower. */
export function hasDedupeCollision(
  jobs: Iterable<Pick<Job, 'dedupeKey' | 'dedupeScope' | 'status'>>,
  key: string | undefined,
  scope: DedupeScope,
  requiresActiveSlot = false,
): boolean {
  if (!key) return false
  const allowFollower = scope === 'pending' && !requiresActiveSlot
  for (const job of jobs) {
    if (job.dedupeKey !== key) continue
    if (job.status === 'pending') return true
    if (
      job.status === 'active' &&
      (!allowFollower || (job.dedupeScope ?? 'pending+active') !== scope)
    ) {
      return true
    }
  }
  return false
}
