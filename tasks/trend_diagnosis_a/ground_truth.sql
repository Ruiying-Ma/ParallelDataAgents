(i.i_current_price >= (SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY i_current_price) FROM item))
    <> (s.channel <> 'store')