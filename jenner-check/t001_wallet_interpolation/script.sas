/* Bitcoin_Crypto_Active_wallets.csv (first 30 rows) inline, in place of the PROC IMPORT of the local file */
data bitcoin_crypto_active;
infile datalines dsd truncover;
input Date_orig :$10. n_unique_addresses :$12. Excel_Date;
datalines;
12/29/2016,"512,157",42733
1/1/2017,"355,325",42736
1/4/2017,"545,609",42739
1/7/2017,"503,341",42742
1/10/2017,"541,168",42745
1/13/2017,"466,561",42748
1/16/2017,"473,647",42751
1/19/2017,"516,339",42754
1/22/2017,"428,798",42757
1/25/2017,"514,639",42760
1/28/2017,"461,292",42763
1/31/2017,"523,037",42766
2/3/2017,"560,375",42769
2/6/2017,"440,410",42772
2/9/2017,"575,008",42775
2/12/2017,"422,085",42778
2/15/2017,"495,897",42781
2/18/2017,"510,386",42784
2/21/2017,"487,721",42787
2/24/2017,"590,852",42790
2/27/2017,"501,497",42793
3/2/2017,"565,742",42796
3/5/2017,"524,843",42799
3/8/2017,"526,233",42802
3/11/2017,"518,976",42805
3/14/2017,"561,535",42808.04167
3/17/2017,"532,934",42811.04167
3/20/2017,"512,638",42814.04167
3/23/2017,"537,475",42817.04167
3/26/2017,"462,863",42820.04167
;
run;
data crypto_wallet;
set bitcoin_crypto_active;
rename n_unique_addresses = wallets_char;
sasdate = round(excel_date)-21916;
if sasdate<20818 then delete;
record+1;
run;


data wallets_compare;
set crypto_wallet;
format wallets 9.;
wallets=input(wallets_char,comma9.);
wallets_next=lag(wallets);
wallets_daydiff=wallets_next-wallets;
run;

proc sort data= wallets_compare; by record; run;
data days_wallet;
set wallets_compare;
do i=0 to 2;
	new_date=sasdate+i;
	new_date1=put(new_date,date9.);
	change_val=i*(wallets_daydiff/3);
	new_wallet=sum(wallets,change_val);
	format new_wallet 9.;
output;
end;
keep new_date new_date1 new_wallet;
run;

data wallets2;
length year 4 week_str week_str $2 unique_week $6;
set days_wallet;
if new_date<20820 then delete;
year = year(new_date);
new_date = round(new_date);
week = week(new_date,'w');
week_str = week;
if week<10 then week_Str=cat(0,week);
unique_week = cats(year,week_Str);
run;

