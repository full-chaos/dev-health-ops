-- Revision 0171 downgrade (0171 -> 0170): refused. The revision is forward-only: it copied grants into three places and
-- kept the legacy grants beside them, so nothing records which ask_dev grant was copied and which was already there.
-- A restore point from before the copy brings the old state back; the next release copies again.
DO $$
BEGIN
    RAISE EXCEPTION 'revision 0171 cannot be reverted: the legacy ask_dev grant was copied and the copied rows are not marked'
        USING ERRCODE = 'feature_not_supported';
END
$$;
