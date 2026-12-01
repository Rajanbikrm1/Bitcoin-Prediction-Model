/* mock weekly rows with the columns price_wallet carries (coin_avg, new_wallet, coin_day), several days per week */
data price_wallet;
input unique_week :$6. coin_avg new_wallet coin_day;
datalines;
201701 1011 598477 1005
201701 1031 520638 1022
201701 1010 565292 1017
201701 992 445863 1000
201702 969 588473 975
201702 966 359829 958
201702 991 459621 983
201702 991 373779 998
201703 1015 365495 1023
201703 1000 598368 997
201703 1050 514477 1058
201703 1027 501284 1035
201704 1047 362999 1044
201704 1022 495926 1016
201704 1029 459874 1023
201704 1068 380878 1076
201705 1077 496868 1072
201705 1060 502462 1068
201705 1111 399249 1112
201705 1093 493587 1085
201706 1135 365624 1144
201706 1131 480132 1138
201706 1155 553745 1155
201706 1184 503501 1188
;
run;
proc means data = price_wallet noprint;
class unique_week; var coin_avg new_wallet coin_day; output out = price_wallet_7days;
run;

data price_walet_7days_final;
length year 4;
set price_wallet_7days;
where _type_>0 and _stat_ = 'MEAN';
year2 = substr(unique_week,1,4);
year = year2+0;
drop _type_ _stat_ _freq_ year2;
run;
