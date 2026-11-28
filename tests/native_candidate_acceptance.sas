/* Native SAS 9.4 qualification for the base macro after repair.
   Run in a fresh batch session, working directory = reconciliation repository root.
   Use synthetic WORK fixtures only. These thresholds are a test policy. */
options errorcheck=strict mprint;
%let failures=0;
%macro fail(message);
    %let failures=%eval(&failures+1);
    %put ERROR: AUDIT CHECK FAILED - &message;
%mend;
%macro require_rows(table, filter, expected, label);
    %local observed;
    %if not %sysfunc(exist(&table)) %then %do;
        %fail(&label - missing &table);
        %return;
    %end;
    %let observed=UNREAD;
    proc sql noprint;
        select count(*) into :observed trimmed from &table
        %if %length(%superq(filter)) %then %do; where &filter %end;
        ;
    quit;
    %if &sqlrc ne 0 or &observed ne &expected %then %do;
        %fail(&label - expected &expected observed &observed);
    %end;
    %else %put NOTE: AUDIT CHECK PASSED - &label;
%mend;
%include "src/enterprise_reconciliation_diagnostic.sas";
%macro qualify;
    %if not %sysmacexist(DATASET_RECONCILIATION_REPORT) %then %do;
        %put ERROR: AUDIT - the published macro did not compile.;
        %abort return 12;
    %end;
    /* Separate physical library catches one-level WORK fallbacks. */
    data _null_;
        length folder $1024;
        folder=dcreate('err acceptance',pathname('work'));
        if missing(folder) then abort return 12;
        call symputx('audit_folder',folder,'G');
    run;
    libname errqa "&audit_folder";
    data work.audit_a;
        length id amount 8 note $240;
        do id=1 to 10;
            amount=100;
            note=repeat('a',199);
            if id=2 then substr(note,201,1)='A';
            if id=3 then amount=.;
            output;
        end;
    run;
    data work.audit_b;
        set work.audit_a;
        if id=2 then substr(note,201,1)='B';
        if id=3 then amount=100;
        if id=4 then amount=.;
        if id=5 then amount=125;
    run;
    %DATASET_RECONCILIATION_REPORT(dA=work.audit_a,dB=work.audit_b,keys=id,
        outlib=errqa,add_wide_view=YES,export_csv=YES,csv_dir="&audit_folder",
        csv_auto_guard=YES,csv_max_rows=1,csv_sample_on_guard=YES);
    %require_rows(errqa.recon_run_metadata,,1,Current run provenance in requested library);
    %require_rows(errqa.recon_final_report,%str(category='VALUE_DIFF'),4,Full detail is four cells);
    %require_rows(errqa.recon_final_report,%str(id=2 and item='NOTE'),1,Change after byte 200);
    %require_rows(errqa.recon_final_report,%str(id=3 and item='AMOUNT'),1,Missing to present);
    %require_rows(errqa.recon_final_report,%str(id=4 and item='AMOUNT'),1,Present to missing);
    %require_rows(errqa.recon_final_report,%str(id=5 and item='AMOUNT'),1,Two observed values);
    %require_rows(errqa.recon_final_summary_by_variable,
        %str(variable='AMOUNT' and n_keys_differ=3 and abs(diff_rate-.30)<1e-10),1,Amount rate uses all ten eligible pairs);
    %require_rows(errqa.recon_final_summary_by_variable,
        %str(variable='NOTE' and n_keys_differ=1 and abs(diff_rate-.10)<1e-10),1,Note rate independent of one-row CSV cap);
    /* Reopen the delivered file before the second run replaces it. The fixture
       has no embedded line breaks, and the three summaries use the full input. */
    proc import datafile="&audit_folder/recon_final_report.csv"
        out=work.filed_sample dbms=csv replace;
        getnames=yes; guessingrows=max;
    run;
    %require_rows(work.filed_sample,,1,Filed detail respects the one-row cap);
    proc sql;
        create table work.filed_sample_match as
        select s.id from work.filed_sample as s inner join errqa.recon_final_report as d
            on s.id=d.id and s.category=d.category and s.item=d.item;
    quit;
    %require_rows(work.filed_sample_match,,1,Filed detail identifies a genuine reported cell);
    %require_rows(errqa.recon_run_metadata,
        %str(csv_scope='SAMPLE' and discrepancy_rows=4 and matched_keys=10),
        1,Sampling receipt retains full denominators);
    /* Output dictionary promises fields with A_ and B_ prefixes. */
    %require_rows(errqa.recon_final_wide_by_key,
        %str(id=5 and strip(A_AMOUNT)='100' and strip(B_AMOUNT)='125'),1,Wide output preserves each side);
    %DATASET_RECONCILIATION_REPORT(dA=work.audit_a,dB=work.audit_a,keys=id,
        outlib=errqa,add_wide_view=NO,export_csv=YES,csv_dir="&audit_folder");
    %require_rows(errqa.recon_final_report,,0,Second run has no discrepancies);
    %require_rows(errqa.recon_final_summary_counts,%str(n_differences>0),0,Second run has no prior-run counts);
    %if %sysfunc(exist(errqa.recon_final_wide_by_key)) %then %do;
        %require_rows(errqa.recon_final_wide_by_key,,0,Second run exposes no obsolete wide rows);
    %end;
    /* The documented README invocation: actual WORK.A, WORK.B, WORK.VAR_CONFIG,
       a two-part numeric/character ID and configurable field decisions. */
    data work.A;
        length loan_id 8 customer_id $3 name $40 amount post_ts 8;
        format post_ts datetime19.;
        do loan_id=1 to 3;
            customer_id=cats('C',loan_id); name='Alice'; amount=100;
            post_ts='01JAN2025:12:00:00'dt; output;
        end;
    run;
    data work.B;
        set work.A;
        name=' ALICE'; post_ts=post_ts+1;
        if loan_id=2 then amount=125;
        if loan_id=3 then do; loan_id=4; customer_id='C4'; end;
    run;
    data work.var_config;
        length var_name $32 class_override $10 char_trim char_upper exclude_from_report $3
               num_tol date_tol_days time_tol_secs datetime_tol_secs delta_pct_tol 8;
        var_name='name'; class_override='CHAR'; char_trim='YES'; char_upper='YES'; output;
        call missing(of _all_);
        var_name='post_ts'; class_override='DATETIME'; datetime_tol_secs=1; output;
        call missing(of _all_);
        var_name='amount'; class_override='NUMERIC'; num_tol=.01; delta_pct_tol=.004; output;
    run;
    %DATASET_RECONCILIATION_REPORT(dA=work.A,dB=work.B,keys=loan_id customer_id,
        outlib=work,var_config=work.var_config,check_keys_unique=YES,
        respect_exclusions_tests12=YES,add_numeric_deltas=YES,add_wide_view=YES);
    %if &DRR_STATUS ne SUCCESS %then %fail(Public two-key run rejected);
    %require_rows(work.recon_run_metadata,%str(run_id="&DRR_RUN_ID"),1,Installed receipt matches the current success token);
    %require_rows(work.recon_final_report,%str(category='KEY_ONLY_IN_ONE'),2,Two one-sided composite keys);
    %require_rows(work.recon_final_report,%str(category='VALUE_DIFF'),1,One governed cell change);
    %require_rows(work.recon_final_report,%str(item='AMOUNT' and loan_id=2 and customer_id='C2' and delta_abs=25),1,Measured composite-key amount change);
    %require_rows(work.recon_final_summary_by_variable,%str(variable='AMOUNT' and n_matched_keys=2 and diff_rate=.5),1,Two matched keys in denominator);
    %require_rows(work.recon_final_summary_by_variable,%str(variable='NAME' and n_keys_differ=0),1,Normalized name remains in denominator);
    proc sql noprint;
        select run_id into :prior_id trimmed from work.recon_run_metadata;
    quit;
    data work.bad_b; set work.B work.B; run;
    %DATASET_RECONCILIATION_REPORT(dA=work.A,dB=work.bad_b,keys=loan_id customer_id,var_config=work.var_config);
    %if &DRR_STATUS ne REJECTED %then %fail(Duplicate source accepted);
    data work.bad_b; set work.B; if loan_id=2 then customer_id=''; run;
    %DATASET_RECONCILIATION_REPORT(dA=work.A,dB=work.bad_b,keys=loan_id customer_id);
    %if &DRR_STATUS ne REJECTED %then %fail(Incomplete composite key accepted);
    %DATASET_RECONCILIATION_REPORT(dA=work.A,dB=work.B,keys=loan_id loan_id);
    %if &DRR_STATUS ne REJECTED %then %fail(Repeated key argument accepted);
    %DATASET_RECONCILIATION_REPORT(dA=work.A,dB=work.B,keys=not_in_source);
    %if &DRR_STATUS ne REJECTED %then %fail(Unknown business key accepted);
    data work.has_reserved; set work.A; item=loan_id; run;
    %DATASET_RECONCILIATION_REPORT(dA=work.has_reserved,dB=work.has_reserved,keys=item);
    %if &DRR_STATUS ne REJECTED %then %fail(Reserved report key accepted);
    %DATASET_RECONCILIATION_REPORT(dA=work.A,dB=work.B,keys=loan_id customer_id,var_config=work.missing_policy);
    %if &DRR_STATUS ne REJECTED %then %fail(Named missing policy accepted);
    %DATASET_RECONCILIATION_REPORT(dA=work.A,dB=work.B,keys=loan_id customer_id,var_config=work.A);
    %if &DRR_STATUS ne REJECTED %then %fail(Malformed policy accepted);
    data work.bad_policy; set work.var_config work.var_config; run;
    %DATASET_RECONCILIATION_REPORT(dA=work.A,dB=work.B,keys=loan_id customer_id,var_config=work.bad_policy);
    %if &DRR_STATUS ne REJECTED %then %fail(Duplicate field policy accepted);
    data work.bad_policy; set work.var_config; num_tol=-1; run;
    %DATASET_RECONCILIATION_REPORT(dA=work.A,dB=work.B,keys=loan_id customer_id,var_config=work.bad_policy);
    %if &DRR_STATUS ne REJECTED %then %fail(Negative field tolerance accepted);
    %DATASET_RECONCILIATION_REPORT(dA=work.recon_final_report,dB=work.B,keys=loan_id customer_id);
    %if &DRR_STATUS ne REJECTED %then %fail(Input/output alias accepted);
    %require_rows(work.recon_run_metadata,%str(run_id="&prior_id"),1,Rejected followups preserve prior receipt);
    %require_rows(work.recon_final_report,%str(item='AMOUNT' and delta_abs=25),1,Prior governed fields survive invalid inputs);

    data work.edge_a; length id balance x 8 note $240; do id=1 to 3;
        balance=1e11; x=.A; note=repeat('a',210); output; end;
    run;
    data work.edge_b; set work.edge_a;
        if id=1 then do; balance=balance+.0625; x=.B; substr(note,206,1)='Z'; end;
        if id=2 then x=0;
    run;
    %DATASET_RECONCILIATION_REPORT(dA=work.edge_a,dB=work.edge_b,keys=id,outlib=errqa,
        add_wide_view=YES,wide_max_items=1,export_csv=NO);
    %if &DRR_STATUS ne SUCCESS %then %fail(Precision and missingness controls rejected);
    %require_rows(errqa.recon_final_report,%str(item='BALANCE' and delta_abs=.0625),1,Zero tolerance at high magnitude);
    %require_rows(errqa.recon_final_report,%str(item='X'),2,Distinct special missings and zero);
    %require_rows(errqa.recon_char_long_values,%str(id=1 and substr(raw_b,206,1)='Z'),1,Complete character evidence survives);
    %require_rows(errqa.recon_wide_columns,%str(item='X'),1,Top-ranked field retained);
    %require_rows(errqa.recon_wide_columns,,1,Wide cap respected);
    /* RC2: _NAME_ is a valid payload and can be one-sided. Its values must
       neither name generated columns nor hide independent changed cells. */
    data work.name_left;
        length id amount 8 _NAME_ $8 note $8;
        id=1; amount=100; _NAME_='SALES'; note='OPEN'; output;
    run;
    data work.name_right;
        length id amount 8 note $8;
        id=1; amount=.; note='HELD'; output;
    run;
    %DATASET_RECONCILIATION_REPORT(dA=work.name_left,dB=work.name_right,keys=id,outlib=errqa,add_wide_view=NO);
    %if &DRR_STATUS ne SUCCESS %then %fail(One-sided _NAME_ payload rejected);
    %require_rows(errqa.recon_vars_only_in_one,%str(name='_NAME_' and side='A_ONLY'),1,One-sided _NAME_ schema);
    %require_rows(errqa.recon_final_report,
        %str(id=1 and category='VALUE_DIFF' and item='AMOUNT' and strip(valueA)='100' and strip(valueB)='.'),
        1,One-sided _NAME_ preserves known-to-missing amount);
    %require_rows(errqa.recon_final_report,
        %str(id=1 and category='VALUE_DIFF' and item='NOTE' and strip(valueA)='OPEN' and strip(valueB)='HELD'),
        1,One-sided _NAME_ preserves character change);
    data work.name_common_a;
        set work.name_left;
        length col1 $8;
        _NAME_='COL1'; col1='ORIGINAL';
    run;
    data work.name_common_b;
        set work.name_common_a;
        amount=125; note='HELD'; _NAME_='NAME'; col1='REVISED';
    run;
    %DATASET_RECONCILIATION_REPORT(dA=work.name_common_a,dB=work.name_common_b,keys=id,outlib=errqa,add_wide_view=NO);
    %if &DRR_STATUS ne SUCCESS %then %fail(Common _NAME_ payload rejected);
    %require_rows(errqa.recon_final_report,%str(category='VALUE_DIFF'),4,Common _NAME_ full changed-cell count);
    %require_rows(errqa.recon_final_report,%str(item='_NAME_' and strip(valueA)='COL1' and strip(valueB)='NAME'),1,Common _NAME_ retained as payload);
    %require_rows(errqa.recon_final_report,%str(item='COL1' and strip(valueA)='ORIGINAL' and strip(valueB)='REVISED'),1,Real COL1 retained as payload);
    %require_rows(errqa.recon_final_report,%str(item='NOTE' and strip(valueA)='OPEN' and strip(valueB)='HELD'),1,Common _NAME_ preserves character change);
    %require_rows(errqa.recon_final_report,%str(item='AMOUNT' and strip(valueA)='100' and strip(valueB)='125'),1,Common _NAME_ preserves numeric change);
    data work.empty; set work.edge_a(obs=0); run;
    %DATASET_RECONCILIATION_REPORT(dA=work.empty,dB=work.edge_b,keys=id,outlib=errqa,add_wide_view=NO);
    %if &DRR_STATUS ne SUCCESS %then %fail(Empty A input rejected);
    %require_rows(errqa.recon_final_report,%str(category='KEY_ONLY_IN_ONE'),3,Empty side still reports three unmatched keys);
    %require_rows(errqa.recon_final_summary_by_variable,%str(n_matched_keys=0 and missing(diff_rate)),3,No matched subjects means no rate);

    %if &failures>0 or &syscc>4 %then %do;
        %put ERROR: NATIVE CANDIDATE QUALIFICATION FAILED. Failures=&failures SYSCC=&syscc.;
        %abort return 12;
    %end;
    %put NOTE: NATIVE CANDIDATE FIXTURE PASSED.;
%mend;
%qualify;
