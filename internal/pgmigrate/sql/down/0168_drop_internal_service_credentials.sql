-- Revision 0168 downgrade (0168 -> 0167): refused. The revision is forward-only: public.internal_service_credentials and
-- its rows are gone, and nothing keeps them. A restore point from before the drop brings the table back; the next release
-- drops it again.
DO $$
BEGIN
    RAISE EXCEPTION 'revision 0168 cannot be reverted: public.internal_service_credentials was dropped and its rows are not kept'
        USING ERRCODE = 'feature_not_supported';
END
$$;
