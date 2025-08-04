from mrjob.job import MRJob
from mrjob.step import MRStep
class customerorders(MRJob): 
    """ The goal of this mapreduce job is to use the data files in /dataset/orders to compute, for every combination of number of invoice NO part , the total number of differet part of invoice . So, when the job is finished, each line of the output should contain parts of invoice for key and how many times as the value  """
    def steps(self):
        return [MRStep(mapper=self.id_mapper,reducer=self.id_reducer),MRStep(reducer=self.sum_reducer)]
    
    def id_mapper(self,key,line):
        parts = line.split("\t")

        if len(parts) ==2:#country sheets
            (customerID,country) = (parts[0],parts[1])
            if customerID != "CustomerID":
                self.set_status("alive") #the heartbeat

        elif len(parts) ==3:#items sheets
            (stockCode,description,unitPrice) = (parts[0],parts[1],parts[2])
            if stockCode !="StockCode":
                self.set_status("alive") #the heartbeat
        
        else:#order sheets
            (invoiceNo,stockCode,quantity,invoiceDate,customerID) = (parts[0],parts[1],parts[2],parts[3],parts[4])
            if invoiceNo !="InvoiceNo":
                """check is or not data"""
                yield(invoiceNo,1)
     
    def id_reducer(self,key,value_list):
        yield(sum(value_list),1)    
    
    def sum_reducer(self,key,value_list):
        yield(key,sum(value_list))

if __name__ == '__main__':
    customerorders.run()
