/* Native qualification driver for a repaired DATASET_RECONCILIATION_REPORT.
   Reads the synthetic CSV projections produced by prepare_native.py.
   ERR_RUN_ROOT is that prepared directory. ERR_MACRO_FILE is the exact
   candidate SAS source. Use a fresh SAS 9.4 batch session. */

options errorabend source source2;
%let root=%sysget(ERR_RUN_ROOT);
%let macrofile=%sysget(ERR_MACRO_FILE);
%macro stop_run(message);
    %put ERROR: CAMPAIGN QUALIFICATION FAILED - &message;
    %abort return 12;
%mend;
%macro load_candidate;
    %if not %length(%superq(root)) or not %length(%superq(macrofile)) %then
        %stop_run(Supply ERR_RUN_ROOT and ERR_MACRO_FILE);
    filename macsrc "&macrofile";
    %if not %sysfunc(fexist(macsrc)) %then %stop_run(Candidate source file absent);
    %if %sysmacexist(dataset_reconciliation_report) %then
        %stop_run(Use a fresh session for source-bound compilation);
    %include macsrc;
    %if not %sysmacexist(dataset_reconciliation_report) %then
        %stop_run(Candidate macro did not compile);
    %if &syscc > 4 %then %stop_run(Compilation recorded a SAS error);
%mend;
%load_candidate;

%let fields=decision_outcome approved_amount approved_expected_loss_amount
    approved_monthly_payment_proxy approved_payment_to_income_ratio primary_reason_code
    secondary_reason_code tertiary_reason_code decision_path decision_resolution_source;
%macro read_side(run, side);
    data work.cds_&side;
        infile "&root/runs/&run..csv" dsd dlm=',' firstobs=2 truncover lrecl=32767 encoding='utf-8';
        length application_id $12 decision_outcome $32 approved_amount approved_expected_loss_amount
               approved_monthly_payment_proxy approved_payment_to_income_ratio 8 primary_reason_code
               secondary_reason_code tertiary_reason_code decision_path decision_resolution_source $200;
        input application_id :$12. decision_outcome :$32.
              approved_amount :best32. approved_expected_loss_amount :best32.
              approved_monthly_payment_proxy :best32. approved_payment_to_income_ratio :best32.
              primary_reason_code :$200. secondary_reason_code :$200. tertiary_reason_code :$200.
              decision_path :$200. decision_resolution_source :$200.;
        if application_id ne cats('APP-',put(_n_,z8.)) or _error_ then abort return 12;
    run;
    %local n;
    proc sql noprint;
        select count(*) into :n trimmed from work.cds_&side;
    quit;
    %if &n ne 50000 %then %stop_run(&run input row count disagrees);
%mend;

%macro bad_value(rendered, side, field, number);
    %if &number=1 %then %do;
        (case when missing(&side..&field) then strip(&rendered) not in ('','.')
              else input(&rendered,?? best32.) ne &side..&field end)
    %end;
    %else %do;
        (strip(&rendered) ne &side..&field)
    %end;
%mend;

/* Every verified pair must have its own producer-issued token in this session. */
data work.campaign_verified_receipts;
    length group_id $4 run_id $32;
    stop;
run;

%macro qualify_pair(group, baseline, challenger);
    %local i name numeric invalid expected_diff receipt_rows receipt_matches reused detail_rows;
    /* Each pair has its own new output folder and hence its own output libref. */
    libname cgout "&root/results/&group";
    %if %sysfunc(exist(cgout.recon_final_report)) or %sysfunc(exist(cgout.recon_run_metadata)) %then %stop_run(&group has prior native outputs);
    %read_side(&baseline, left);
    %read_side(&challenger, right);
    /* Clear the prior return values so a producer that forgets to set either
       cannot inherit success from another pair. */
    %global DRR_STATUS DRR_RUN_ID;
    %let DRR_STATUS=;
    %let DRR_RUN_ID=;
    %dataset_reconciliation_report(dA=work.cds_left, dB=work.cds_right,
        keys=application_id, outlib=cgout, check_keys_unique=YES, add_wide_view=NO,
        add_numeric_deltas=NO, longvals_enable=NO, export_csv=NO);
    %if %superq(DRR_STATUS) ne SUCCESS %then %stop_run(&group producer did not return SUCCESS);
    %if not %length(%superq(DRR_RUN_ID)) %then %stop_run(&group producer returned no run ID);
    %if not %sysfunc(exist(cgout.recon_run_metadata)) %then %stop_run(&group installed receipt is missing);
    %if &syscc>4 or not %sysfunc(exist(cgout.recon_final_report)) %then
        %stop_run(&group native macro output unavailable);
    /* A correct detail table alone cannot establish that publication finished.
       Require one installed row for this invocation and these two input tables. */
    proc sql noprint;
        select count(*) into :detail_rows trimmed from cgout.recon_final_report;
        select count(*),
               count(case when run_id=symget('DRR_RUN_ID')
                               and upcase(dA)='WORK.CDS_LEFT' and upcase(dB)='WORK.CDS_RIGHT'
                               and upcase(strip(keys))='APPLICATION_ID'
                               and rows_A=50000 and rows_B=50000 and matched_keys=50000
                               and discrepancy_rows=&detail_rows then 1 end)
            into :receipt_rows trimmed, :receipt_matches trimmed from cgout.recon_run_metadata;
        select count(*) into :reused trimmed from work.campaign_verified_receipts
            where upcase(run_id)=upcase(symget('DRR_RUN_ID'));
    quit;
    %if &syscc>4 or &sqlrc ne 0 %then %stop_run(&group receipt could not be verified);
    %if &receipt_rows ne 1 or &receipt_matches ne 1 %then %stop_run(&group installed receipt disagrees);
    %if &reused ne 0 %then %stop_run(&group run ID already verified for a prior pair);
    /* Confirm the field list and the reported A and B values on *every* native
       result. A blank amount for review and a zero amount for decline differ. */
    proc sql noprint;
        select count(*) into :invalid trimmed
        from cgout.recon_final_report as d
        left join work.cds_left as a on a.application_id=d.application_id
        left join work.cds_right as b on b.application_id=d.application_id
        where missing(a.application_id) or missing(b.application_id) or d.category ne 'VALUE_DIFF'
           or case upcase(d.item)
              %do i=1 %to 10;
                %let name=%scan(&fields,&i);
                %let numeric=%eval(&i>=2 and &i<=5);
                when "%upcase(&name)" then
                    (%bad_value(d.valueA,a,&name,&numeric) or %bad_value(d.valueB,b,&name,&numeric))
              %end;
              else 1 end;
    quit;
    %if &sqlrc ne 0 or &invalid ne 0 %then %stop_run(&group invalid field or A/B values);

    proc sort data=cgout.recon_final_report(keep=application_id item)
              out=work.cds_changes;
        by application_id item;
    run;
    data work.cds_actual(keep=application_id changed_mask);
        set work.cds_changes;
        by application_id item;
        retain changed_mask 0;
        if first.application_id then changed_mask=0;
        if not first.item then abort return 12;
        select (upcase(item));
            %do i=1 %to 10;
                when ("%upcase(%scan(&fields,&i))") changed_mask+2**(&i-1);
            %end;
            otherwise abort return 12;
        end;
        if last.application_id then output;
    run;
    data work.cds_expected;
        infile "&root/expected/&group..csv" dsd firstobs=2 truncover lrecl=256;
        length application_id $12 changed_mask 8;
        input application_id :$12. changed_mask :best32.;
        if missing(application_id) or missing(changed_mask) or _error_ then abort return 12;
    run;
    proc compare base=work.cds_expected compare=work.cds_actual criterion=0 method=absolute noprint;
        id application_id;
        var changed_mask;
    run;
    %let expected_diff=&sysinfo;
    %if &expected_diff ne 0 or &syscc>4 %then %stop_run(&group native result differs from cell controls);
    proc sql;
        insert into work.campaign_verified_receipts
            select "&group", run_id from cgout.recon_run_metadata;
    quit;
    %if &syscc>4 or &sqlrc ne 0 %then %stop_run(&group could not record verified run ID);
    %put NOTE: CAMPAIGN PAIR VERIFIED &group &baseline &challenger run_id=&DRR_RUN_ID;
    libname cgout clear;
%mend;
%include "&root/pairs.sas";
%macro finish;
    %if &syscc>4 %then %stop_run(SAS logged an error);
    %put NOTE: CAMPAIGN DRIVER COMPLETED ITS REQUESTED PAIRS.;
%mend;
%finish;
