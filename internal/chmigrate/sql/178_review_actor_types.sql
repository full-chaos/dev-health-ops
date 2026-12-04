-- The provider's actor type of a review's reviewer and of a pull request's author (CHAOS-7987).
--
--   git_pull_request_reviews.reviewer_type  String DEFAULT ''  'bot', 'user' or 'other' as the provider states the reviewer's account
--   git_pull_requests.author_type           String DEFAULT ''  the same for the pull request's author
--
-- GitHub states it (GraphQL __typename on a review author, REST user.type on a pull request author); GitLab states a merge
-- request author's bot flag and none for a reviewer. '' is unknown, never a user. A row stored before this migration reads
-- ''; the next sync of its pull request writes the type. Review edges read the 'bot' rows at read time.
--
-- Neither column is in a sorting key, a partition key or a version column. ADD COLUMN with a constant default changes the
-- table metadata only: no part is rewritten and no mutation is queued. Every statement can run again.
ALTER TABLE git_pull_request_reviews ADD COLUMN IF NOT EXISTS reviewer_type String DEFAULT '';
ALTER TABLE git_pull_requests ADD COLUMN IF NOT EXISTS author_type String DEFAULT '';
