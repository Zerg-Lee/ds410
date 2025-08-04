from mrjob.job import MRJob
from mrjob.step import MRStep
class customerorders(MRJob): 
    """ The goal of this mapreduce job is to use the data files in /dataset/orders to compute, for every combination of country and month, the total quantity of items bought in that country . So, when the job is finished, each line of the output should contain [country, month] for key and monthly order as the value  """
    def steps(self):
        return [MRStep(mapper=self.id_mapper,reducer=self.id_reducer),MRStep(reducer=self.sum_reducer)]
    
    def id_mapper(self,key,line):
        parts = line.split("\t")

        if len(parts) ==2:#country sheets
            (customerID,country) = (parts[0],parts[1])
            if customerID != "CustomerID":
                yield(customerID,country)

        elif len(parts) ==3:#items sheets
            (stockCode,description,unitPrice) = (parts[0],parts[1],parts[2])
            if stockCode !="StockCode":
                self.set_status("alive") #the heartbeat
        
        else:#order sheets
            (invoiceNo,stockCode,quantity,invoiceDate,customerID) = (parts[0],parts[1],parts[2],parts[3],parts[4])
            if invoiceNo !="InvoiceNo":
                """check is or not data"""
                (invoicemonth,invoicedate,invoice_year_and_time)= invoiceDate.split("/")
                """the quantity data with time"""
                yield(customerID,[invoicemonth,quantity])

    def id_reducer(self,key,value_list):
        the_value_list =list(value_list)
        country=""
        the_month_list=[0]*12
        for value in the_value_list:
            if isinstance(value, str):#the country should be str
                country = value;
                break
        for value in the_value_list:
            if isinstance(value, list):#the ordermonth and quantity should be a list
                (invoicemonth,quantity)=value
                for month in range(1,13):# find which month
                    if int(invoicemonth) == month:
                        the_month_list[(month-1)] = the_month_list[(month-1)] + int(quantity)# add month prder on it
        yield (country,the_month_list)
    
    def sum_reducer(self,key,value_list):
        the_month_list=[0]*12
        for value in value_list:
            for month in range(1,13):
                the_month_list[month-1] = the_month_list[month-1] + value[month-1] #sum up
        for month in range(1,13):
            if the_month_list[month-1] != 0:
                yield ([key,str(month)],the_month_list[month-1])

if __name__ == '__main__':
    customerorders.run() 
